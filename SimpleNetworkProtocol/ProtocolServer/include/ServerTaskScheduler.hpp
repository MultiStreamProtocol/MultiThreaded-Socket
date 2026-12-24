#pragma once

#include <cstdint>
#include <memory>
#include <stop_token>

#include "FileSystem/ResponseDiskJob.hpp"
#include "IServerTaskScheduler.hpp"
#include "MessageWriter.hpp"
#include "RequestLane.hpp"
#include "RequestProgress.hpp"
#include "ResponseFuseNetworkJob.hpp"
#include "TaskScheduler.hpp"

namespace FastTransport::TaskQueue {

class ServerTaskScheduler final : public TaskSchedulerBase, public IServerTaskScheduler {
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
    // Main queue.
    void RunRequest(const std::stop_token& stop, ResponseFuseNetworkJob& job, std::uint32_t session);
    void StartDiskJob(const std::stop_token& stop, std::unique_ptr<ResponseDiskJob>&& job, std::uint32_t session);
    // On a thread that may wait for the disk.
    void RunDiskJob(const std::stop_token& stop, ResponseDiskJob& job, Message&& writerPackets, std::uint32_t session);
    // Runs the job; one that changes files is counted (RequestProgress).
    Message Execute(const std::stop_token& stop, ResponseFuseNetworkJob& job, Protocol::MessageWriter& writer);

    // Main queue.
    RequestLane _lane;
    // Used by the requests in the lane, so by one at a time.
    RequestProgress _progress;
    // The writes of the lane, in order. A disk slower than the network does not
    // hold up what overtakes them.
    TaskQueue _writeQueue;
    // Dedicated queue for InotifyWatcherJob so it doesn't block the mainQueue.
    TaskQueue _inotifyQueue;
};

} // namespace FastTransport::TaskQueue
