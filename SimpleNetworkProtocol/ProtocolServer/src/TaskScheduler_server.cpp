#include "ServerTaskScheduler.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stop_token>
#include <utility>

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
    // Stop and join the own queues first — their workers may schedule onto
    // _mainQueue. Then drain the common queues BEFORE returning, so the vptr
    // transition into ~TaskSchedulerBase happens with no live workers that
    // could observe a half-changed vtable via virtual dispatch on `*this`.
    _inotifyQueue.RequestStop();
    _writeQueue.RequestStop();
    _inotifyQueue.Join();
    _writeQueue.Join();
    ShutdownCommonQueues();
}

void ServerTaskScheduler::BeginSession(std::stop_token stop)
{
    LOGGER() << "[ServerTaskScheduler] " << "the client was started anew";
    // The writes that wait need the files of the last session.
    _lane.Run(std::move(stop), [this](const std::stop_token& /*stop*/) { Tree().ForgetClient(); });
}

void ServerTaskScheduler::ScheduleResponseFuseNetworkJob(std::unique_ptr<ResponseFuseNetworkJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        if (job->GetReader().Overtakes()) {
            RunRequest(stop, *job, GetSession());
            return;
        }
        _lane.Run(std::move(stop), [job = std::move(job), session = GetSession(), this](const std::stop_token& laneStop) {
            RunRequest(laneStop, *job, session);
        });
    });
}

void ServerTaskScheduler::RunRequest(const std::stop_token& stop, ResponseFuseNetworkJob& job, std::uint32_t session)
{
    ZoneScopedN("TaskScheduler::RunRequest");
    static constexpr size_t MaxWriterPackets = 1100;
    // A reply may need all of them, and one wait may bring only a few.
    while (FreeSendPackets().size() < MaxWriterPackets && !stop.stop_requested()) {
        ZoneScopedN("RunRequest::Send2Wait");
        auto freePackets = Connection().Send2(stop, IPacket::List());
        FreeSendPackets().splice(std::move(freePackets));
    }
    assert(!FreeSendPackets().empty());
    Protocol::MessageWriter writer(FreeSendPackets().TryGenerate(MaxWriterPackets));
    Message freePackets = Execute(stop, job, writer);
    freePackets.splice(job.GetFreeReadPackets());

    auto writedPackets = writer.GetWritedPackets();
    TRACER() << "writedPackets.size(): " << writedPackets.size();
    if (!writedPackets.empty()) {
        ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(std::move(writedPackets), session));
    }

    if (!freePackets.empty()) {
        ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
    }
    FreeSendPackets().splice(writer.GetPackets());
    TRACER() << "1freePackets.size(): " << FreeSendPackets().size();
}

ServerTaskScheduler::Message ServerTaskScheduler::Execute(const std::stop_token& stop, ResponseFuseNetworkJob& job, Protocol::MessageWriter& writer)
{
    ZoneScopedN("TaskScheduler::Execute");
    const std::uint64_t request = job.GetReader().GetId();
    writer.SetId(request);
    if (job.GetReader().Overtakes()) {
        // Others may be using _progress.
        return job.ExecuteResponse(stop, writer, Tree());
    }
    using Repeat = ResponseFuseNetworkJob::Repeat;
    auto repeat = Repeat::No;
    if (job.GetReader().IsRepeated() && request <= _progress.GetBegun()) {
        repeat = request <= _progress.GetDone() ? Repeat::Done : Repeat::Maybe;
    }
    job.SetProgress(_progress, repeat);
    const bool counted = job.ChangesFiles() && request != 0 && repeat != Repeat::Done;
    if (counted) {
        _progress.Begin(request);
    }
    Message freePackets = job.ExecuteResponse(stop, writer, Tree());
    if (counted) {
        _progress.Finish(request, job.GetResult());
    }
    return freePackets;
}

void ServerTaskScheduler::ScheduleResponseDiskJob(std::unique_ptr<ResponseDiskJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        const std::uint32_t session = GetSession();
        if (job->GetReader().Overtakes()) {
            assert(!job->ChangesFiles());
            StartDiskJob(stop, std::move(job), session);
            return;
        }
        const bool write = job->ChangesFiles();
        auto start = [job = std::move(job), session, this](const std::stop_token& laneStop) mutable {
            StartDiskJob(laneStop, std::move(job), session);
        };
        if (write) {
            _lane.RunWrite(std::move(stop), std::move(start));
        } else {
            _lane.Run(std::move(stop), std::move(start));
        }
    });
}

void ServerTaskScheduler::StartDiskJob(const std::stop_token& stop, std::unique_ptr<ResponseDiskJob>&& job, std::uint32_t session)
{
    // Phase 1 (mainQueue): allocate send packets — _freeSendPackets is mainQueue-only.
    ZoneScopedN("TaskScheduler::StartDiskJob");
    FreeSendPackets().splice(Connection().TryGetFreeSendPackets());
    // Only the packets the reply needs: a read takes a share of the pool,
    // not 1100 packets of it.
    static constexpr size_t MaxWriterPackets = 1100;
    job->ReadRequest();
    const size_t neededPackets = std::min(job->GetWriterPacketsNeeded(), MaxWriterPackets);
    while (FreeSendPackets().size() < neededPackets && !stop.stop_requested()) {
        ZoneScopedN("StartDiskJob::Send2Wait");
        auto freePackets = Connection().Send2(stop, IPacket::List());
        FreeSendPackets().splice(std::move(freePackets));
    }
    assert(!FreeSendPackets().empty());
    auto writerPackets = FreeSendPackets().TryGenerate(neededPackets);

    // Phase 2: the blocking work.
    const bool write = job->ChangesFiles();
    auto run = [job = std::move(job), writerPackets = std::move(writerPackets), session, write, this](std::stop_token diskStop) mutable {
        RunDiskJob(diskStop, *job, std::move(writerPackets), session);
        if (write) {
            // After its answer was scheduled: those of later requests follow it.
            PostToMainQueue([this](const std::stop_token& mainStop) { _lane.OnWritten(mainStop); });
        }
    };
    if (write) {
        _writeQueue.Async(std::move(run));
    } else {
        PostToDiskQueue(std::move(run));
    }
}

void ServerTaskScheduler::RunDiskJob(const std::stop_token& stop, ResponseDiskJob& job, Message&& writerPackets, std::uint32_t session)
{
    ZoneScopedN("TaskScheduler::RunDiskJob");
    Protocol::MessageWriter writer(std::move(writerPackets));
    Message unusedDataPackets;
    if (job.ChangesFiles()) {
        unusedDataPackets = Execute(stop, job, writer);
    } else {
        // Not in the lane any more.
        writer.SetId(job.GetReader().GetId());
        unusedDataPackets = job.ExecuteResponse(stop, writer, Tree());
    }
    Message freeRecvPackets = job.GetFreeReadPackets();

    auto writedPackets = writer.GetWritedPackets();
    TRACER() << "RunDiskJob writedPackets.size(): " << writedPackets.size();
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
}

void ServerTaskScheduler::ScheduleInotifyWatcherJob(std::unique_ptr<InotifyWatcherJob>&& job)
{
    _inotifyQueue.Async([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleInotifyWatcherJob");
        job->ExecuteMainRead(stop, *this);
    });
}

} // namespace FastTransport::TaskQueue
