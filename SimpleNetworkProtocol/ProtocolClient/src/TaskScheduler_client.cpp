#include "ClientTaskScheduler.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <stop_token>

#include "FileSystem/DropUnusedMetadataJob.hpp"
#include "FileSystem/FileCache/DropUnusedCacheJob.hpp"
#include "FileSystem/FlushTimesJob.hpp"
#include "FileTree.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "FuseNetworkJob.hpp"
#include "Logger.hpp"
#include "ResponseInFuseNetworkJob.hpp"
#include "SendMessageJob.hpp"

#define TRACER() TRACE_LOGGER() << "[TaskScheduler] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

// ===========================================================================
// Client-only implementation: handlers for outgoing requests, incoming
// responses, and FUSE-side cache tree work.
// ===========================================================================

ClientTaskScheduler::ClientTaskScheduler(IConnection& connection, FileTree& fileTree)
    : TaskSchedulerBase(connection, fileTree)
    , _housekeeper([this](std::stop_token stop) {
        static constexpr auto Interval = std::chrono::seconds(1);
        std::mutex mutex;
        std::condition_variable_any wake;
        std::unique_lock lock(mutex);
        auto lastDrop = std::chrono::steady_clock::now();
        while (!wake.wait_for(lock, stop, Interval, [] { return false; }) && !stop.stop_requested()) {
            if (Tree().HasPendingTimes()) {
                ScheduleFlushTimes();
            }
            // Often enough to keep data at most a tenth longer than asked.
            const auto now = std::chrono::steady_clock::now();
            const bool dropNow = now - lastDrop >= std::min<std::chrono::steady_clock::duration>(Tree().GetDataLifetime() / 10, std::chrono::minutes(1));
            if (dropNow || Tree().HasMoreToDrop()) {
                ScheduleFuseNetworkJob(std::make_unique<DropUnusedMetadataJob>(Tree()));
            }
            if (dropNow) {
                lastDrop = now;
                for (std::size_t shard = 0; shard < FileTree::ShardCount; ++shard) {
                    ScheduleCacheTreeJob(std::make_unique<DropUnusedCacheJob>(shard));
                }
            }
        }
    })
{
}

ClientTaskScheduler::~ClientTaskScheduler() // NOLINT(bugprone-exception-escape)
{
    _housekeeper.request_stop();
    _housekeeper.join();
    // Drain the common queues BEFORE returning so the vptr transition into
    // ~TaskSchedulerBase happens with no live workers that could observe a
    // half-changed vtable via virtual dispatch on `*this`.
    ShutdownCommonQueues();
}

void ClientTaskScheduler::ScheduleFuseNetworkJob(std::unique_ptr<FuseNetworkJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleFuseNetworkJob");
        static constexpr size_t MaxWriterPackets = 1100;
        const size_t neededPackets = std::max<size_t>(job->GetWriterPacketsNeeded(), 1);
        assert(neededPackets <= MaxWriterPackets);
        while (FreeSendPackets().size() < neededPackets && !stop.stop_requested()) {
            auto freePackets = Connection().Send2(stop, IPacket::List());
            FreeSendPackets().splice(std::move(freePackets));
        }
        assert(!FreeSendPackets().empty());
        auto writerPackets = FreeSendPackets().TryGenerate(MaxWriterPackets);
        Protocol::MessageWriter writer(std::move(writerPackets));
        job->AttachTree(Tree());
        Message freePackets = job->ExecuteMain(stop, writer);
        freePackets.splice(job->GetFreeReadPackets());

        auto writedPackets = writer.GetWritedPackets();
        TRACER() << "writedPackets.size() 2: " << writedPackets.size();
        if (!writedPackets.empty()) {
            ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(std::move(writedPackets)));
        }

        if (!freePackets.empty()) {
            ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
        }
        FreeSendPackets().splice(writer.GetPackets());
        TRACER() << "2freePackets.size(): " << FreeSendPackets().size();
    });
}

void ClientTaskScheduler::ScheduleFlushTimes()
{
    ScheduleFuseNetworkJob(std::make_unique<FlushTimesJob>(Tree()));
}

void ClientTaskScheduler::ScheduleResponseInFuseNetworkJob(std::unique_ptr<ResponseInFuseNetworkJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleResponseInFuseNetworkJob");
        assert(!FreeSendPackets().empty());
        Message freePackets = job->ExecuteResponse(*this, stop, Tree());
        freePackets.splice(job->GetFreeReadPackets());

        if (!freePackets.empty()) {
            ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
        }
    });
}

} // namespace FastTransport::TaskQueue
