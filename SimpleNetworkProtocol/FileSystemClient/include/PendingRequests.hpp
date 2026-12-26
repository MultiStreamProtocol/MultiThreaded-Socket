#pragma once

#include <fuse3/fuse_lowlevel.h>

#include <cassert>
#include <cstdint>
#include <unordered_map>
#include <utility>

#include "FuseRequestTracker.hpp"

namespace FastTransport::FileSystem {

// The requests of applications that wait for the server's answer, by the ID of
// the message sent for them. The server gets the ID, not the request: an answer
// to an unknown one, or a second answer, finds nothing here. Whoever takes a
// request replies to it.
//
// The client's main queue owns it, so there is no lock. Only the scheduler's
// destructor uses it elsewhere, when its queues have ended.
class PendingRequests {
public:
    void Add(std::uint64_t requestId, fuse_req_t request)
    {
        assert(requestId != 0);
        [[maybe_unused]] const bool added = _requests.emplace(requestId, request).second;
        assert(added);
    }

    // nullptr if nobody waits for this answer.
    [[nodiscard]] fuse_req_t Take(std::uint64_t requestId)
    {
        const auto node = _requests.extract(requestId);
        return node.empty() ? nullptr : node.mapped();
    }

    // No answer will come: replies to all with `error`.
    void FailAll(int error)
    {
        for (const auto& [requestId, request] : std::exchange(_requests, {})) {
            // The process may be gone by now.
            FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), error));
        }
    }

private:
    std::unordered_map<std::uint64_t, fuse_req_t> _requests;
};

} // namespace FastTransport::FileSystem
