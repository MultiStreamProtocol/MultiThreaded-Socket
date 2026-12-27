#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <set>
#include <span>
#include <utility>
#include <vector>

#include "ChangeJournal.hpp"
#include "LocalChange.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"

namespace FastTransport::TaskQueue {

// Client, main queue: the requests the server has not answered, as they were
// sent. When the server was started anew they are sent again
// (SessionRecovery::Recover). They name files and handles by IDs that
// the new server is told first, so they still mean the same.
class RequestLog {
public:
    struct Request {
        // What the client did without waiting for the answer.
        LocalChange change;
        std::size_t size = 0;
        // What follows the header of the message: this and then the data.
        ChangeJournal::Bytes head;
        // Null if there is none, or if the journal has it.
        ChangeJournal::Data data;
        // Sent ahead of earlier requests that waited (FileSystem::RequestOrder).
        bool overtakes = false;
        // An fsync asked for it to be done ahead of its order (Hurry).
        bool hurried = false;
    } __attribute__((aligned(128)));

    // With a journal, the changes outlive the process.
    explicit RequestLog(ChangeJournal* journal)
        : _journal(journal)
    {
    }
    RequestLog()
        : RequestLog(nullptr)
    {
    }

    // The ID for the next message. The answer carries it too.
    [[nodiscard]] std::uint64_t NextId() noexcept { return ++_lastId; }
    // Tells the server whose IDs these are (MessageType::RequestHello).
    [[nodiscard]] std::uint64_t GetClientId() const noexcept { return _clientId; }

    // The message with the last ID was sent.
    // `context` is for the journal: empty for what need not go there. `data`, if
    // not null, is what the message ends with; it is not copied.
    void Add(Protocol::MessageWriter& message, LocalChange&& change, const JournalContext& context, ChangeJournal::Data data, bool overtakes, ChangeJournal::DataPlace place);
    void Add(Protocol::MessageWriter& message, LocalChange&& change, const JournalContext& context, ChangeJournal::Data data, bool overtakes)
    {
        Add(message, std::move(change), context, std::move(data), overtakes, ChangeJournal::DataPlace::Journal);
    }
    // The packets it was sent in, if they were kept: they are sent once more
    // (Protocol::SharedPackets::TakeAgain).
    [[nodiscard]] ChangeJournal::Data GetPackets(std::uint64_t requestId, const Request& request) const;
    // Otherwise: writes the message once more, without the header.
    void Write(std::uint64_t requestId, const Request& request, Protocol::MessageWriter& writer) const;
    // The server answers its requests in order, save for those it hands to a
    // disk thread, and those come to its main queue in order too. So with this
    // answer it has also done all earlier requests that get none. If this one
    // overtook others or was hurried, that holds only for those that overtook.
    LocalChange Answered(std::uint64_t requestId);
    // A server started anew: the one before had done everything up to `done`.
    // Drops what need not be sent again; the rest will be, in the order of the IDs.
    void DropDone(std::uint64_t done);
    // The files whose data the unanswered requests up to `done` change. The
    // server does not do these again.
    [[nodiscard]] std::set<std::shared_ptr<FileSystem::Leaf>> GetWritten(std::uint64_t done) const;

    [[nodiscard]] std::uint64_t GetLastId() const noexcept { return _lastId; }
    [[nodiscard]] bool IsPending(std::uint64_t requestId) const { return _requests.contains(requestId); }
    // Whether requests that keep the order wait before the last of `needed`
    // (in order) that are not among them.
    [[nodiscard]] bool OthersWait(std::span<const std::uint64_t> needed) const;
    // The server holds them until the fsync comes: far less than its packets
    // (PacketPools), or the fsync would never arrive.
    static constexpr std::size_t MaxHurriedBytes = 16UL * 1024 * 1024;
    // An fsync needs these done before the others; false if they are too many.
    // Their answers do not tell of the requests before them.
    bool Hurry(std::span<const std::uint64_t> needed);

    // The last answered request that did not overtake others: all before it are done.
    [[nodiscard]] std::uint64_t GetDone() const noexcept { return _done; }

    [[nodiscard]] std::size_t Size() const noexcept { return _requests.size(); }
    [[nodiscard]] const std::map<std::uint64_t, Request>& GetRequests() const noexcept { return _requests; }
    [[nodiscard]] static MessageType TypeOf(std::span<const std::byte> content);

private:
    static std::uint64_t MakeClientId();
    // Those before `end`.
    void DropSilent(std::deque<std::uint64_t>& silent, std::uint64_t end);

    ChangeJournal* _journal;

    std::uint64_t _clientId = MakeClientId();
    std::uint64_t _lastId = 0;
    std::uint64_t _done = 0;
    std::map<std::uint64_t, Request> _requests;
    // Those of _requests that get no answer.
    std::deque<std::uint64_t> _silent;
    std::deque<std::uint64_t> _silentOvertaking;
    // Later than _done.
    std::set<std::uint64_t> _hurried;
};

} // namespace FastTransport::TaskQueue
