#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <thread>
#include <unordered_set>

#include "ChangeJournal.hpp"
#include "IClientTaskScheduler.hpp"
#include "JournalReplay.hpp"
#include "MessageWriter.hpp"
#include "RequestLog.hpp"
#include "SendPool.hpp"
#include "TaskScheduler.hpp"

namespace FastTransport::TaskQueue {

class ClientTaskScheduler final : public TaskSchedulerBase, public IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    // The journal keeps changes the server does not have; without one they are
    // lost with the process.
    ClientTaskScheduler(IConnection& connection, FileTree& fileTree, ChangeJournal* journal);
    ClientTaskScheduler(IConnection& connection, FileTree& fileTree)
        : ClientTaskScheduler(connection, fileTree, nullptr)
    {
    }
    ClientTaskScheduler(const ClientTaskScheduler&) = delete;
    ClientTaskScheduler(ClientTaskScheduler&&) = delete;
    ClientTaskScheduler& operator=(const ClientTaskScheduler&) = delete;
    ClientTaskScheduler& operator=(ClientTaskScheduler&&) = delete;
    ~ClientTaskScheduler() override;

    void ScheduleFuseNetworkJob(std::unique_ptr<FuseNetworkJob>&& job) override;
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<ResponseInFuseNetworkJob>&& job) override;
    void ScheduleFlushTimes() override;
    [[nodiscard]] std::shared_ptr<Protocol::SendPool> GetSendPool() override { return _sendPool; }
    void OnServerReady(std::stop_token stop, std::uint64_t done, std::uint64_t begun) override;

protected:
    // The server was started anew. Requests are kept, not sent, until it has told
    // what its last run had done.
    void BeginSession(std::stop_token stop) override;

private:
    // Ends the waiting fsyncs with EIO when the server has been silent for too
    // long (ClientSession::GetServerTimeout). Their data stays queued.
    void FailSyncsIfServerIsGone();

    void SendHello(const std::stop_token& stop);
    // Tells a server that was started anew the files and handles the client has,
    // then sends the unanswered requests again.
    void Recover(const std::stop_token& stop, std::uint64_t done, std::uint64_t begun);
    // The files as the server has them after request `done`: the client may be
    // ahead of it (LocalChange).
    void SendReclaimedLeaves(const std::stop_token& stop, std::uint64_t done);
    void SendReclaimedFiles(const std::stop_token& stop, std::uint64_t done);
    // Sends the changes of the earlier client that is next in the journal, and
    // then the hello of this one.
    void Replay(const std::stop_token& stop, JournalReplay& replay, std::uint64_t done, std::uint64_t begun);
    void BeginNextReplay();
    [[nodiscard]] std::uint64_t GetShare();
    // Main queue. Has at least `packets` in FreeSendPackets, unless `stop` or the
    // connection is closed. It keeps few more: the writes need the others.
    bool FillFreeSendPackets(const std::stop_token& stop, std::size_t packets);
    // Main queue. Sends what `write` writes, at most `packets`.
    void SendMessage(const std::stop_token& stop, std::uint64_t messageId, std::size_t packets, const std::function<void(Protocol::MessageWriter&)>& write);

    std::shared_ptr<Protocol::SendPool> _sendPool;
    RequestLog _requestLog;
    ChangeJournal* _journal;
    // Main queue: the changes of an earlier client go first.
    std::optional<JournalReplay> _replay;
    std::unordered_set<std::uint64_t> _skipped;
    // Main queue: between BeginSession and OnServerReady.
    bool _recovering = false;

    // Sends the file times set on the client to the server once a second, and
    // drops the data nobody uses any more.
    std::jthread _housekeeper;
};

} // namespace FastTransport::TaskQueue
