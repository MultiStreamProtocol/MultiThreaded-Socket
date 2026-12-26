#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <stop_token>
#include <unordered_set>

#include "ChangeJournal.hpp"
#include "IMessageSender.hpp"
#include "JournalReplay.hpp"
#include "MessageReader.hpp"
#include "RequestLog.hpp"

namespace FastTransport::FileSystem {
class FileTree;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Client, main queue: how a session with the server begins. A server that was
// started anew is told the files and handles the client has and gets the
// unanswered requests again. Changes an earlier client left in the journal go
// first.
class SessionRecovery {
public:
    // Without a journal there are no earlier clients.
    SessionRecovery(FileSystem::FileTree& tree, RequestLog& requestLog, ChangeJournal* journal, IMessageSender& sender);

    // The client was started: says hello.
    void Start(const std::stop_token& stop);
    // The server was started anew. Requests are kept, not sent, until it has told
    // what its last run had done.
    void OnServerRestarted(const std::stop_token& stop);
    // The server answered the hello (IClientTaskScheduler::OnServerReady).
    void OnServerReady(const std::stop_token& stop, std::uint64_t done, std::uint64_t begun);

    // Requests are not to be sent now: they are sent from the RequestLog later.
    [[nodiscard]] bool IsRecovering() const noexcept { return _recovering; }
    // All answers are for an earlier client.
    [[nodiscard]] bool IsReplaying() const noexcept { return _replay.has_value(); }
    void NoteReplayAnswer(Protocol::MessageReader& reader) const;

private:
    void SendHello(const std::stop_token& stop);
    // Tells the server the files and handles the client has, then sends the
    // unanswered requests again.
    void Recover(const std::stop_token& stop, std::uint64_t done, std::uint64_t begun);
    void SendReclaimedLeaves(const std::stop_token& stop, std::uint64_t done);
    void SendReclaimedFiles(const std::stop_token& stop, std::uint64_t done);
    // Sends the changes of the earlier client that is next in the journal, and
    // then the hello of this one.
    void Replay(const std::stop_token& stop, JournalReplay& replay, std::uint64_t done, std::uint64_t begun);
    void BeginNextReplay();
    [[nodiscard]] std::uint64_t GetShare() const;

    std::reference_wrapper<FileSystem::FileTree> _tree;
    std::reference_wrapper<RequestLog> _requestLog;
    ChangeJournal* _journal;
    std::reference_wrapper<IMessageSender> _sender;
    // The changes of an earlier client go first.
    std::optional<JournalReplay> _replay;
    std::unordered_set<std::uint64_t> _skipped;
    // From the start of the server, or of a replay, to OnServerReady.
    bool _recovering = false;
};

} // namespace FastTransport::TaskQueue
