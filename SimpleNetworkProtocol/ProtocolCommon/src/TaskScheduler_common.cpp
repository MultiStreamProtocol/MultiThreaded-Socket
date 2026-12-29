#include "TaskScheduler.hpp"
#include <Tracy.hpp>

#include <cassert>
#include <condition_variable>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <stop_token>

#include "CacheTreeJob.hpp"
#include "DiskJob.hpp"
#include "ITaskScheduler.hpp"
#include "Job.hpp"
#include "Logger.hpp"
#include "MainJob.hpp"
#include "MainReadJob.hpp"
#include "ReadNetworkJob.hpp"
#include "RunJob.hpp"
#include "SendMessageJob.hpp"
#include "WriteNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[TaskScheduler] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    // Called while `error` is handled, so that std::terminate names it too. If
    // even the logging fails, noexcept ends the process.
    [[noreturn]] void EndProcess(const std::exception& error) noexcept // NOLINT(bugprone-exception-escape)
    {
        LOGGER() << "[TaskScheduler] " << "the connection cannot be read any more: " << error.what();
        std::terminate();
    }
} // namespace

// ===========================================================================
// Common implementation: ctor/dtor, generic Schedule, Wait, and the
// Schedule methods that exist on both server and client sides.
// ===========================================================================

TaskSchedulerBase::TaskSchedulerBase(IConnection& connection, FileTree& fileTree)
    : _connection(connection)
    , _fileTree(fileTree)
    , _session(connection.GetSession())
{
    connection.ExpectRestart();
}

TaskSchedulerBase::~TaskSchedulerBase() // NOLINT(bugprone-exception-escape)
{
    // Defensive: derived destructors are required to call ShutdownCommonQueues
    // before returning so worker threads cannot read `*this`'s vptr while it is
    // transitioning from the derived to the base class. Calling it again here
    // is a no-op (TaskQueue::Join on an already-joined queue is a no-op).
    ShutdownCommonQueues();
}

void TaskSchedulerBase::ShutdownCommonQueues() noexcept
{
    // No logging here — this runs from destructors and must be noexcept; the
    // Logger may throw on allocation. Per-queue stop/join calls are noexcept.
    // Phase 1: signal all common workers to stop.
    for (auto& cacheQueue : _cacheTreeQueues) {
        cacheQueue.RequestStop();
    }
    for (auto& diskQueue : _diskQueues) {
        diskQueue.RequestStop();
    }
    _mainQueue.RequestStop();
    _readNetworkQueue.RequestStop();

    // Phase 2: join all common workers.
    _readNetworkQueue.Join();
    _mainQueue.Join();
    for (auto& diskQueue : _diskQueues) {
        diskQueue.Join();
    }
    for (auto& cacheQueue : _cacheTreeQueues) {
        cacheQueue.Join();
    }
}

void TaskSchedulerBase::Schedule(std::unique_ptr<Job>&& job)
{
    job->Accept(*this, std::move(job));
}

void TaskSchedulerBase::Wait(std::stop_token stop)
{
    std::mutex mutex;
    std::unique_lock<std::mutex> lock(mutex);
    std::condition_variable_any stopCondition;
    stopCondition.wait(lock, stop, [] { return false; });
}

void TaskSchedulerBase::OnConnectionRestarted()
{
    PostToMainQueue([this, session = Connection().GetSession()](std::stop_token stop) {
        _session = session;
        BeginSession(stop);
    });
}

void TaskSchedulerBase::AddFreeSendPackets(Message&& packets)
{
    packets.splice(std::move(_freeSendPackets));
    _freeSendPackets = std::move(packets);
}

void TaskSchedulerBase::ScheduleMainJob(std::unique_ptr<MainJob>&& job)
{
    _mainQueue.Async([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleMainJob");
        auto freePackets = _connection.get().Send2(stop, IPacket::List());
        AddFreeSendPackets(std::move(freePackets));

        TRACER() << "3freePackets.size(): " << _freeSendPackets.size();
        _freeSendPackets = RunJob(*job, [&] { return job->ExecuteMain(stop, *this, std::move(_freeSendPackets)); });
        assert(!_freeSendPackets.empty());
    });
}

void TaskSchedulerBase::ScheduleMainReadJob(std::unique_ptr<MainReadJob>&& job)
{
    _mainQueue.Async([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleMainReadJob");
        RunJob(*job, [&] { job->ExecuteMainRead(stop, *this); });
    });
}

void TaskSchedulerBase::ScheduleWriteNetworkJob(std::unique_ptr<WriteNetworkJob>&& job)
{
    // Here, not on a queue of its own: the connection only notes the message and wakes
    // its thread. To wake another one for that cost more.
    ZoneScopedN("TaskScheduler::ScheduleWriteNetworkJob");
    const auto now = std::move(job);
    RunJob(*now, [&] { now->ExecuteWriteNetwork({}, *this, _connection); });
}

void TaskSchedulerBase::ScheduleReadNetworkJob(std::unique_ptr<ReadNetworkJob>&& job)
{
    _readNetworkQueue.Async([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleReadNetworkJob");
        try {
            RunJob(*job, [&] { job->ExecuteReadNetwork(stop, *this, _connection); });
        } catch (const std::exception& e) {
            if (stop.stop_requested()) {
                throw;
            }
            // Nobody reads the connection any more. Every request would wait
            // forever; a process that ends is noticed, and its changes recovered.
            EndProcess(e);
        }
    });
}

void TaskSchedulerBase::ScheduleDiskJob(std::unique_ptr<DiskJob>&& job)
{
    const auto inode = job->GetWrittenInode();
    const size_t idx = (inode ? FileSystem::CacheIndex::ShardForInode(*inode) : _nextDiskQueue.fetch_add(1, std::memory_order_relaxed)) % DiskThreadCount;
    _diskQueues.at(idx).Async([job = std::move(job), this, idx](std::stop_token /*stop*/) mutable {
        ZoneScopedN("TaskScheduler::ScheduleDiskJob");
        auto freeDiskPackets = RunJob(*job, [&] { return job->ExecuteDisk(*this, std::move(_freeDiskPackets.at(idx))); });
        _freeDiskPackets.at(idx) = std::move(freeDiskPackets);
    });
}

void TaskSchedulerBase::ReturnFreeDiskPackets(Protocol::IPacket::List&& packets)
{
    const size_t idx = _nextDiskQueue.fetch_add(1, std::memory_order_relaxed) % DiskThreadCount;
    _diskQueues.at(idx).Async([packets = std::move(packets), this, idx](std::stop_token /*stop*/) mutable {
        _freeDiskPackets.at(idx).splice(std::move(packets));
    });
}

void TaskSchedulerBase::ReturnFreeRecvPackets(Protocol::IPacket::List&& packets)
{
    _connection.get().AddFreeRecvPackets(std::move(packets));
}

void TaskSchedulerBase::ScheduleCacheTreeJob(std::unique_ptr<CacheTreeJob>&& job)
{
    const size_t idx = FileSystem::CacheIndex::ShardForInode(job->GetInode());
    _cacheTreeQueues.at(idx).Async([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleCacheTreeJob");
        RunJob(*job, [&] { job->ExecuteCachedTree(*this, stop, _fileTree); });
    });
}

} // namespace FastTransport::TaskQueue
