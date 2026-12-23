#pragma once

#include <thread>

#include "IClientTaskScheduler.hpp"
#include "TaskScheduler.hpp"

namespace FastTransport::TaskQueue {

class ClientTaskScheduler final : public TaskSchedulerBase, public IClientTaskScheduler {
public:
    ClientTaskScheduler(IConnection& connection, FileTree& fileTree);
    ClientTaskScheduler(const ClientTaskScheduler&) = delete;
    ClientTaskScheduler(ClientTaskScheduler&&) = delete;
    ClientTaskScheduler& operator=(const ClientTaskScheduler&) = delete;
    ClientTaskScheduler& operator=(ClientTaskScheduler&&) = delete;
    ~ClientTaskScheduler() override;

    void ScheduleFuseNetworkJob(std::unique_ptr<FuseNetworkJob>&& job) override;
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<ResponseInFuseNetworkJob>&& job) override;
    void ScheduleFlushTimes() override;

private:
    // Sends the file times set on the client to the server once a second, and
    // drops the data nobody uses any more.
    std::jthread _housekeeper;
};

} // namespace FastTransport::TaskQueue
