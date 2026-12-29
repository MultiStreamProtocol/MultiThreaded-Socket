#pragma once

#include <array>
#include <atomic>

#include "FileTree.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "ITaskScheduler.hpp"
#include "Job.hpp"
#include "Queue.hpp"

namespace FastTransport::TaskQueue {

// Common scheduler base. Holds the queues / state that are shared between the
// server and client schedulers. Concrete derived classes (ServerTaskScheduler,
// ClientTaskScheduler) are defined in ProtocolServer/ProtocolClient and add
// the side-specific queues + Schedule methods.
class TaskSchedulerBase : public virtual ITaskScheduler {
protected:
    using IConnection = FastTransport::Protocol::IConnection;
    using Message = FastTransport::Protocol::IPacket::List;
    using FileTree = FileSystem::FileTree;

public:
    TaskSchedulerBase(IConnection& connection, FileTree& fileTree);
    TaskSchedulerBase(const TaskSchedulerBase&) = delete;
    TaskSchedulerBase(TaskSchedulerBase&&) = delete;
    TaskSchedulerBase& operator=(const TaskSchedulerBase&) = delete;
    TaskSchedulerBase& operator=(TaskSchedulerBase&&) = delete;
    ~TaskSchedulerBase() override;

    void Schedule(std::unique_ptr<Job>&& job) override;
    void Wait(std::stop_token stop) override;

    void ScheduleMainJob(std::unique_ptr<MainJob>&& job) override;
    void ScheduleMainReadJob(std::unique_ptr<MainReadJob>&& job) override;
    // Runs it at once, on any thread.
    void ScheduleWriteNetworkJob(std::unique_ptr<WriteNetworkJob>&& job) override;
    void ScheduleReadNetworkJob(std::unique_ptr<ReadNetworkJob>&& job) override;
    void ScheduleDiskJob(std::unique_ptr<DiskJob>&& job) override;
    void ScheduleCacheTreeJob(std::unique_ptr<CacheTreeJob>&& job) override;
    void OnConnectionRestarted() override;
    void ReturnFreeDiskPackets(FastTransport::Protocol::IPacket::List&& packets) override;
    void ReturnFreeRecvPackets(FastTransport::Protocol::IPacket::List&& packets) override;

protected:
    // Main queue: the other side has forgotten everything (OnConnectionRestarted).
    // Jobs that ran before belong to the last session: what they send is dropped.
    virtual void BeginSession(std::stop_token stop) = 0;
    // Main queue: the session messages are made for now.
    [[nodiscard]] std::uint32_t GetSession() const noexcept { return _session; }

    // Stop and join the common queues. Derived destructors must call this BEFORE
    // they return, so worker threads cannot make virtual calls on `*this` while
    // the vptr transitions from the derived to the base class. Idempotent.
    void ShutdownCommonQueues() noexcept;

    // Protected accessors so derived ScheduleXxx implementations can post to
    // common queues and reach common state without exposing data members.
    [[nodiscard]] IConnection& Connection() noexcept { return _connection.get(); }
    [[nodiscard]] FileTree& Tree() noexcept { return _fileTree.get(); }
    [[nodiscard]] Message& FreeSendPackets() noexcept { return _freeSendPackets; }
    // To the front: they are the next ones to be taken. Those used last are still in the
    // cache of the CPU; at the end they would go round the whole pool first.
    void AddFreeSendPackets(Message&& packets);

    template <class Fn>
    void PostToMainQueue(Fn&& task)
    {
        _mainQueue.Async(std::forward<Fn>(task));
    }

    // Dispatches `task` onto one of the disk queues using round-robin shard
    // selection. Used by derived schedulers that need disk-side work outside
    // the standard DiskJob path.
    template <class Fn>
    void PostToDiskQueue(Fn&& task)
    {
        const size_t idx = _nextDiskQueue.fetch_add(1, std::memory_order_relaxed) % DiskThreadCount;
        _diskQueues.at(idx).Async(std::forward<Fn>(task));
    }

private:
    static constexpr size_t DiskThreadCount = 4;
    static constexpr size_t CacheTreeThreadCount = FileSystem::CacheIndex::ShardCount;

    // Data members must be declared before queues so that queues (and their
    // worker threads) are destroyed first, before the data they access.
    std::reference_wrapper<IConnection> _connection;
    std::reference_wrapper<FileTree> _fileTree;
    std::array<Message, DiskThreadCount> _freeDiskPackets;
    Message _freeSendPackets;
    std::uint32_t _session;
    std::atomic<size_t> _nextDiskQueue { 0 };

    // Common worker queues. Derived destructors call ShutdownCommonQueues()
    // before returning so all workers are joined before these LockedList
    // members are destroyed AND before the vptr transitions to the base.
    TaskQueue _readNetworkQueue;
    TaskQueue _mainQueue;
    std::array<TaskQueue, DiskThreadCount> _diskQueues;
    // CacheTreeJob is shard-affine by inode and used by both sides
    // (server SetPieceOnDiskJob, client FuseReadFileJob/ApplyBlockCacheJob/etc.).
    std::array<TaskQueue, CacheTreeThreadCount> _cacheTreeQueues;
};

} // namespace FastTransport::TaskQueue
