#pragma once

#include <fuse3/fuse_lowlevel.h>

#include <cstdint>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace FastTransport::FileSystem {

// The fsync requests of applications that wait for the server. Whoever takes one
// replies to it: the server's answer, or the client when it has not heard of the
// server for too long. The other finds nothing. Any thread.
//
// The server gets the ID, not the request: after a late answer the request's
// address may belong to another one.
class PendingSyncs {
public:
    std::uint64_t Add(fuse_req_t request)
    {
        const std::scoped_lock lock(_mutex);
        _requests.emplace(++_lastId, request);
        return _lastId;
    }

    // nullptr if it has its reply.
    [[nodiscard]] fuse_req_t Take(std::uint64_t syncId)
    {
        const std::scoped_lock lock(_mutex);
        const auto node = _requests.extract(syncId);
        return node.empty() ? nullptr : node.mapped();
    }

    [[nodiscard]] bool Contains(std::uint64_t syncId) const
    {
        const std::scoped_lock lock(_mutex);
        return _requests.contains(syncId);
    }

    [[nodiscard]] std::vector<fuse_req_t> TakeAll()
    {
        const std::scoped_lock lock(_mutex);
        std::vector<fuse_req_t> requests;
        requests.reserve(_requests.size());
        for (const auto& [syncId, request] : _requests) {
            requests.push_back(request);
        }
        _requests.clear();
        return requests;
    }

private:
    mutable std::mutex _mutex;
    std::unordered_map<std::uint64_t, fuse_req_t> _requests;
    std::uint64_t _lastId = 0;
};

} // namespace FastTransport::FileSystem
