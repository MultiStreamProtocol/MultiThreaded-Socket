#include "ServerTaskScheduler.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <memory>
#include <stop_token>

#include "FileSystem/ResponseDiskJob.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "InotifyWatcherJob.hpp"
#include "Logger.hpp"
#include "RequestProgress.hpp"
#include "ResponseFuseNetworkJob.hpp"
#include "SendMessageJob.hpp"

#define TRACER() TRACE_LOGGER() << "[TaskScheduler] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

// ===========================================================================
// Server-only implementation: handlers for incoming requests, outgoing
// responses, server-side disk reads, and inotify watching.
// ===========================================================================

ServerTaskScheduler::ServerTaskScheduler(IConnection& connection, FileTree& fileTree)
    : TaskSchedulerBase(connection, fileTree)
    , _progress(fileTree.GetCacheFolder() / "progress")
{
}

ServerTaskScheduler::~ServerTaskScheduler() // NOLINT(bugprone-exception-escape)
{
    // Stop and join the inotify queue first — its worker may schedule onto
    // _mainQueue. Then drain the common queues BEFORE returning, so the vptr
    // transition into ~TaskSchedulerBase happens with no live workers that
    // could observe a half-changed vtable via virtual dispatch on `*this`.
    _inotifyQueue.RequestStop();
    _inotifyQueue.Join();
    ShutdownCommonQueues();
}

void ServerTaskScheduler::BeginSession(std::stop_token /*stop*/)
{
    LOGGER() << "[ServerTaskScheduler] " << "the client was started anew";
    Tree().ForgetClient();
}

void ServerTaskScheduler::ScheduleResponseFuseNetworkJob(std::unique_ptr<ResponseFuseNetworkJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleResponseFuseNetworkJob");
        static constexpr size_t MaxWriterPackets = 1100;
        // A reply may need all of them, and one wait may bring only a few.
        while (FreeSendPackets().size() < MaxWriterPackets && !stop.stop_requested()) {
            ZoneScopedN("ScheduleResponseFuseNetworkJob::Send2Wait");
            auto freePackets = Connection().Send2(stop, IPacket::List());
            FreeSendPackets().splice(std::move(freePackets));
        }
        assert(!FreeSendPackets().empty());
        auto writerPackets = FreeSendPackets().TryGenerate(MaxWriterPackets);
        Protocol::MessageWriter writer(std::move(writerPackets));
        writer.SetId(job->GetReader().GetId());
        const std::uint64_t request = job->GetReader().GetId();
        using Repeat = ResponseFuseNetworkJob::Repeat;
        auto repeat = Repeat::No;
        if (job->GetReader().IsRepeated() && request <= _progress.GetBegun()) {
            repeat = request <= _progress.GetDone() ? Repeat::Done : Repeat::Maybe;
        }
        job->SetProgress(_progress, repeat);
        const bool counted = job->ChangesFiles() && request != 0 && repeat != Repeat::Done;
        if (counted) {
            _progress.Begin(request);
        }
        Message freePackets = [&] {
            ZoneScopedN("ScheduleResponseFuseNetworkJob::ExecuteResponse");
            return job->ExecuteResponse(stop, writer, Tree());
        }();
        if (counted) {
            _progress.Finish(request, job->GetResult());
        }
        freePackets.splice(job->GetFreeReadPackets());

        auto writedPackets = writer.GetWritedPackets();
        TRACER() << "writedPackets.size(): " << writedPackets.size();
        if (!writedPackets.empty()) {
            ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(std::move(writedPackets), GetSession()));
        }

        if (!freePackets.empty()) {
            ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
        }
        FreeSendPackets().splice(writer.GetPackets());
        TRACER() << "1freePackets.size(): " << FreeSendPackets().size();
    });
}

void ServerTaskScheduler::ScheduleResponseDiskJob(std::unique_ptr<ResponseDiskJob>&& job)
{
    // Phase 1 (mainQueue): allocate send packets — _freeSendPackets is mainQueue-only.
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleResponseDiskJob::alloc");
        {
            auto freePackets = Connection().TryGetFreeSendPackets();
            FreeSendPackets().splice(std::move(freePackets));
        }
        // Only the packets the reply needs: a read takes a share of the pool,
        // not 1100 packets of it.
        static constexpr size_t MaxWriterPackets = 1100;
        job->ReadRequest();
        const size_t neededPackets = std::min(job->GetWriterPacketsNeeded(), MaxWriterPackets);
        while (FreeSendPackets().size() < neededPackets && !stop.stop_requested()) {
            ZoneScopedN("ScheduleResponseDiskJob::Send2Wait");
            auto freePackets = Connection().Send2(stop, IPacket::List());
            FreeSendPackets().splice(std::move(freePackets));
        }
        assert(!FreeSendPackets().empty());
        auto writerPackets = FreeSendPackets().TryGenerate(neededPackets);

        // Phase 2 (disk thread): perform the blocking file read.
        PostToDiskQueue(
            [job = std::move(job), writerPackets = std::move(writerPackets), session = GetSession(), this](std::stop_token diskStop) mutable {
                ZoneScopedN("TaskScheduler::ScheduleResponseDiskJob::read");
                Protocol::MessageWriter writer(std::move(writerPackets));
                writer.SetId(job->GetReader().GetId());
                Message unusedDataPackets = job->ExecuteResponse(diskStop, writer, Tree());
                Message freeRecvPackets = job->GetFreeReadPackets();

                auto writedPackets = writer.GetWritedPackets();
                TRACER() << "ScheduleResponseDiskJob writedPackets.size(): " << writedPackets.size();
                if (!writedPackets.empty()) {
                    ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(std::move(writedPackets), session));
                }
                if (!freeRecvPackets.empty()) {
                    ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freeRecvPackets)));
                }
                // Unused packets go back to the connection, not through the
                // main queue: a read waiting there for free packets
                // (Connection::Send2) blocks the main queue, and would never
                // get packets queued behind it.
                auto unusedPackets = writer.GetPackets();
                unusedPackets.splice(std::move(unusedDataPackets));
                Connection().AddFreeSendPackets(std::move(unusedPackets));
            });
    });
}

void ServerTaskScheduler::ScheduleInotifyWatcherJob(std::unique_ptr<InotifyWatcherJob>&& job)
{
    _inotifyQueue.Async([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleInotifyWatcherJob");
        job->ExecuteMainRead(stop, *this);
    });
}

} // namespace FastTransport::TaskQueue
