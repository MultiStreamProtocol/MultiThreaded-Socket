#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <stop_token>

#include "FileSystem/ResponseDiskJob.hpp"
#include "IServerTaskScheduler.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "RequestLane.hpp"
#include "RequestProgress.hpp"
#include "ResponseFuseNetworkJob.hpp"
#include "TaskScheduler.hpp"

namespace FastTransport::TaskQueue {

class ServerTaskScheduler final : public TaskSchedulerBase, public IServerTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    ServerTaskScheduler(IConnection& connection, FileTree& fileTree);
    ServerTaskScheduler(const ServerTaskScheduler&) = delete;
    ServerTaskScheduler(ServerTaskScheduler&&) = delete;
    ServerTaskScheduler& operator=(const ServerTaskScheduler&) = delete;
    ServerTaskScheduler& operator=(ServerTaskScheduler&&) = delete;
    ~ServerTaskScheduler() override;

    void ScheduleResponseFuseNetworkJob(std::unique_ptr<ResponseFuseNetworkJob>&& job) override;
    void ScheduleResponseDiskJob(std::unique_ptr<ResponseDiskJob>&& job) override;
    void ScheduleInotifyWatcherJob(std::unique_ptr<InotifyWatcherJob>&& job) override;

protected:
    void BeginSession(std::stop_token stop) override;

private:
    using Mode = RequestLane::Mode;

    // Has a thread of the writes run the next one it was given.
    void WakeWriter(std::size_t thread);
    // Main queue.
    void AddToLane(const std::stop_token& stop, const Protocol::MessageReader& reader, RequestLane::Request&& request);
    void RunRequest(const std::stop_token& stop, ResponseFuseNetworkJob& job, std::uint32_t session, Mode mode);
    // Of a disk job, which does the rest elsewhere.
    // Main queue. Fewer only on `stop` or if the connection is closed. None are kept here: what
    // nobody needs can give back its memory only in the pool.
    Message TakeSendPackets(const std::stop_token& stop, std::size_t count);
    Message TakeReplyPackets(const std::stop_token& stop, const ResponseDiskJob& job);
    void StartDiskJob(const std::stop_token& stop, std::unique_ptr<ResponseDiskJob>&& job, std::uint32_t session);
    // On a thread that may wait for the disk.
    void RunDiskJob(const std::stop_token& stop, ResponseDiskJob& job, Message&& writerPackets, std::uint32_t session, Mode mode);
    // Runs the job. If it throws, the answer is an error: the client's request would wait
    // forever, and so would those that keep the order. Any thread.
    Message AnswerOrRefuse(const std::stop_token& stop, ResponseFuseNetworkJob& job, Protocol::MessageWriter& writer);
    // Runs the job; one that changes files is counted (RequestProgress).
    Message Execute(const std::stop_token& stop, ResponseFuseNetworkJob& job, Protocol::MessageWriter& writer, Mode mode);

    // Main queue: what an fsync needs is done ahead of its order, one after
    // another, and then the fsync.
    struct Hurry {
        struct Step {
            std::uint64_t request;
            // Nothing if somebody else does it.
            std::optional<RequestLane::Taken> taken;
        } __attribute__((aligned(128)));
        std::deque<Step> steps;
        std::unique_ptr<ResponseDiskJob> job;
        std::uint32_t session = 0;
    } __attribute__((aligned(128)));
    void BeginHurry(const std::stop_token& stop, std::unique_ptr<ResponseDiskJob>&& job, std::uint32_t session);
    void GoOn(const std::stop_token& stop, const std::shared_ptr<Hurry>& hurry);

    // Main queue.
    RequestLane _lane;
    RequestProgress _progress;
    static constexpr std::size_t WriteThreadCount = 4;
    // The writes of the lane, those of a file in order. A disk slower than the
    // network does not hold up what overtakes them.
    std::array<TaskQueue, WriteThreadCount> _writeQueues;
    // Has the kernel begin to write big files to the disk. That takes as long as a
    // write to its page cache, so it would hold up the writes, or the reads and fsyncs
    // of the disk queues.
    TaskQueue _writebackQueue;
    // Dedicated queue for InotifyWatcherJob so it doesn't block the mainQueue.
    TaskQueue _inotifyQueue;
};

} // namespace FastTransport::TaskQueue
