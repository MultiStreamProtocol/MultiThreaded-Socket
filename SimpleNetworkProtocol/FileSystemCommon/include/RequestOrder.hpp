#pragma once

#include <algorithm>
#include <cstdint>
#include <limits>

namespace FastTransport::FileSystem {

// Client, main queue: which requests the server has done, for those that may go
// ahead of others still waiting to be sent (IConnection::SendUrgent).
//
// All changes, and what must see them, keep the common order: recovery relies on
// it (RequestLog). Each Leaf knows the last such request about it
// (ClientMetadata::GetLastRequest). A request that changes nothing may overtake the ones
// before it once the server has done that one.
class RequestOrder {
public:
    // The server answered a request that kept the common order, so it has done
    // all requests before it.
    void NoteDone(std::uint64_t request) noexcept { _done = std::max(_done, request); }
    [[nodiscard]] std::uint64_t GetDone() const noexcept { return _done; }

    // Every later request may depend on this one.
    void NoteBarrier(std::uint64_t request) noexcept { _barrier = std::max(_barrier, request); }

    // The server was started anew. Nothing may overtake what tells it of the
    // client's files.
    void BeginSession() noexcept { _barrier = std::numeric_limits<std::uint64_t>::max(); }
    // It was told, and requests up to `last` were sent again.
    void ResumeAfter(std::uint64_t last) noexcept { _barrier = last + 1; }

    // Whether nothing sent before that every later request depends on is left.
    [[nodiscard]] bool IsBarrierDone() const noexcept { return _done >= _barrier; }
    [[nodiscard]] bool IsDone(std::uint64_t request) const noexcept { return IsBarrierDone() && _done >= request; }

private:
    std::uint64_t _done = 0;
    // Until the first answer nothing overtakes the client's hello.
    std::uint64_t _barrier = 1;
};

} // namespace FastTransport::FileSystem
