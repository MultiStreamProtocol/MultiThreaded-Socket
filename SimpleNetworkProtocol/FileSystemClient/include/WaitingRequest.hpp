#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <ostream>
#include <utility>

namespace FastTransport::FileSystem {

// An application's request that has no reply yet. Whoever has it replies, once
// (FUSE_UNTRACK takes it out). One that is destroyed with it, because a job threw or never
// ran, replies EIO: without a reply the application would wait forever.
class WaitingRequest final {
public:
    WaitingRequest() noexcept = default;
    WaitingRequest(std::nullptr_t) noexcept { } // NOLINT(*-explicit-constructor, *-explicit-conversions): no request
    // Takes it over.
    WaitingRequest(fuse_req_t request) noexcept // NOLINT(*-explicit-constructor, *-explicit-conversions): from libfuse
        : _request(request)
    {
    }
    WaitingRequest(const WaitingRequest&) = delete;
    WaitingRequest(WaitingRequest&& that) noexcept
        : _request(that.Take())
    {
    }
    WaitingRequest& operator=(const WaitingRequest&) = delete;
    WaitingRequest& operator=(WaitingRequest&& that) noexcept
    {
        if (this != &that) {
            Fail();
            _request = that.Take();
        }
        return *this;
    }
    ~WaitingRequest() { Fail(); }

    [[nodiscard]] fuse_req_t Take() noexcept { return std::exchange(_request, nullptr); }
    // To ask it something, not to reply.
    [[nodiscard]] fuse_req_t Get() const noexcept { return _request; }

    friend bool operator==(const WaitingRequest& request, std::nullptr_t) noexcept { return request._request == nullptr; } // NOLINT(fuchsia-overloaded-operator)
    friend std::ostream& operator<<(std::ostream& stream, const WaitingRequest& request) { return stream << request._request; } // NOLINT(fuchsia-overloaded-operator)

private:
    void Fail() noexcept;

    fuse_req_t _request = nullptr;
};

// For FUSE_UNTRACK.
inline fuse_req_t TakeForReply(fuse_req_t request) noexcept { return request; }
inline fuse_req_t TakeForReply(WaitingRequest& request) noexcept { return request.Take(); }
inline fuse_req_t TakeForReply(WaitingRequest&& request) noexcept { return request.Take(); } // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved): it is emptied

} // namespace FastTransport::FileSystem
