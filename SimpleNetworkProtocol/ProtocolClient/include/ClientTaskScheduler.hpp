#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <set>
#include <thread>

#include "ChangeJournal.hpp"
#include "IClientTaskScheduler.hpp"
#include "IMessageSender.hpp"
#include "LockedList.hpp"
#include "MessageWriter.hpp"
#include "Queue.hpp"
#include "RequestLog.hpp"
#include "SendPool.hpp"
#include "SessionRecovery.hpp"
#include "TaskScheduler.hpp"

namespace FastTransport::TaskQueue {

class ClientTaskScheduler final : public TaskSchedulerBase, public IClientTaskScheduler, private IMessageSender { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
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
    void ScheduleReadReply(std::unique_ptr<FileCache::ReadReplyJob>&& job) override;
    void FailRequest(std::uint64_t requestId) override;
    [[nodiscard]] std::shared_ptr<Protocol::SendPool> GetSendPool() override { return _sendPool; }
    void OnServerReady(std::stop_token stop, std::uint64_t done, std::uint64_t begun) override;
    [[nodiscard]] std::set<std::shared_ptr<FileSystem::Leaf>> GetUnansweredWrites(std::uint64_t done) const override;

protected:
    void BeginSession(std::stop_token stop) override;

private:
    // Of an answer that does not need the main queue.
    void RunAnswerHere(ResponseInFuseNetworkJob& job);
    // Main queue, before it does anything with _requestLog.
    void NoteAnsweredHere();

    // Ends the waiting fsyncs with EIO when the server has been silent for too
    // long (ClientSession::GetServerTimeout). Their data stays queued.
    void FailSyncsIfServerIsGone();
    // Main queue: FailRequest. Does nothing if nobody waits under this ID.
    void FailPending(std::uint64_t requestId);
    // The same for one of this client for sure.
    void FailWaiting(std::uint64_t requestId);
    void FailSyncs();
    // The job has thrown (ResponseInFuseNetworkJob::OnFailed).
    Message FailAnswer(ResponseInFuseNetworkJob& job);
    // The job threw before its message was complete: undoes what it began, and empties `writer`.
    void DropRequest(FuseNetworkJob& job, std::uint64_t requestId, Protocol::MessageWriter& writer);

    // Main queue. Has at least `packets` in FreeSendPackets, unless `stop` or the
    // connection is closed. It keeps few more: the writes need the others.
    bool FillFreeSendPackets(const std::stop_token& stop, std::size_t packets);
    void SendMessage(const std::stop_token& stop, std::uint64_t messageId, std::size_t packets, const std::function<void(Protocol::MessageWriter&)>& write) override;
    void SendPackets(Message&& packets) override;

    static constexpr std::size_t ReplyThreadCount = 4;

    std::shared_ptr<Protocol::SendPool> _sendPool;
    RequestLog _requestLog;
    // Requests whose answers did not come to the main queue. It is not woken for them, but
    // they are there before any later message: a request that was answered must not be
    // sent again to a new server.
    Containers::LockedList<std::uint64_t> _answeredHere;
    ChangeJournal* _journal;
    SessionRecovery _recovery;

    // Not the disk queues: a reply would wait there for the cache file.
    std::atomic<std::size_t> _nextReplyQueue { 0 };
    std::array<TaskQueue, ReplyThreadCount> _replyQueues;

    // Sends the file times set on the client to the server once a second, and
    // drops the data nobody uses any more.
    std::jthread _housekeeper;
};

} // namespace FastTransport::TaskQueue
