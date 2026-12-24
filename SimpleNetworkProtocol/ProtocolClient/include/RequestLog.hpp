#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <span>
#include <utility>
#include <vector>

#include "LocalChange.hpp"
#include "MessageType.hpp"

namespace FastTransport::TaskQueue {

// Client, main queue: the requests the server has not answered, as they were
// sent. When the server was started anew they are sent again
// (ClientTaskScheduler::Recover). They name files and handles by IDs that
// the new server is told first, so they still mean the same.
class RequestLog {
public:
    struct Request {
        // What follows the header of the message.
        std::vector<std::byte> content;
        // What the client did without waiting for the answer.
        LocalChange change;
    } __attribute__((aligned(128)));

    // The ID for the next message. The answer carries it too.
    [[nodiscard]] std::uint64_t NextId() noexcept { return ++_lastId; }
    // Tells the server whose IDs these are (MessageType::RequestHello).
    [[nodiscard]] std::uint64_t GetClientId() const noexcept { return _clientId; }

    // The message with the last ID was sent.
    void Add(std::vector<std::byte>&& content, LocalChange&& change);
    // The server answers its requests in order, save for those it hands to a
    // disk thread, and those come to its main queue in order too. So with this
    // answer it has also done all earlier requests that get none.
    LocalChange Answered(std::uint64_t requestId);
    // A server started anew: the one before had done everything up to `done`.
    // Drops what need not be sent again.
    void DropDone(std::uint64_t done);

    [[nodiscard]] std::size_t Size() const noexcept { return _requests.size(); }
    [[nodiscard]] const std::map<std::uint64_t, Request>& GetRequests() const noexcept { return _requests; }
    [[nodiscard]] static MessageType TypeOf(std::span<const std::byte> content);

private:
    static std::uint64_t MakeClientId();

    std::uint64_t _clientId = MakeClientId();
    std::uint64_t _lastId = 0;
    std::map<std::uint64_t, Request> _requests;
    // Those of _requests that get no answer.
    std::deque<std::uint64_t> _silent;
};

} // namespace FastTransport::TaskQueue
