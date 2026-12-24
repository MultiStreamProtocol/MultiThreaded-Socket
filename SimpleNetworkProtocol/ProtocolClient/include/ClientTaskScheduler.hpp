#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <thread>

#include "IClientTaskScheduler.hpp"
#include "MessageWriter.hpp"
#include "RequestLog.hpp"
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
    void OnServerReady(std::stop_token stop, std::uint64_t done, std::uint64_t begun) override;

protected:
    // The server was started anew. Requests are kept, not sent, until it has told
    // what its last run had done.
    void BeginSession(std::stop_token stop) override;

private:
    // Ends the waiting fsyncs with EIO when the server has been silent for too
    // long (FileTree::GetServerTimeout). Their data stays queued.
    void FailSyncsIfServerIsGone();

    void SendHello(const std::stop_token& stop);
    // Tells a server that was started anew the files and handles the client has,
    // then sends the unanswered requests again.
    void Recover(const std::stop_token& stop, std::uint64_t done, std::uint64_t begun);
    // The files as the server has them after request `done`: the client may be
    // ahead of it (LocalChange).
    void SendReclaimedLeaves(const std::stop_token& stop, std::uint64_t done);
    void SendReclaimedFiles(const std::stop_token& stop, std::uint64_t done);
    // Main queue. Sends what `write` writes, at most `packets`.
    void SendMessage(const std::stop_token& stop, std::uint64_t messageId, std::size_t packets, const std::function<void(Protocol::MessageWriter&)>& write);

    RequestLog _requestLog;
    // Main queue: between BeginSession and OnServerReady.
    bool _recovering = false;

    // Sends the file times set on the client to the server once a second, and
    // drops the data nobody uses any more.
    std::jthread _housekeeper;
};

} // namespace FastTransport::TaskQueue
