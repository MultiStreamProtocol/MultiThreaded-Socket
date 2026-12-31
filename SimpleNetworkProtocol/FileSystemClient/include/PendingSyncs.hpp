#pragma once

#include <fuse3/fuse_lowlevel.h>

#include <cstdint>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace FastTransport::FileSystem {

struct FileHandle;

// The fsync requests of applications that wait for the server. Whoever takes one
// replies to it: the server's answer, or the client when it has not heard of the
// server for too long. The other finds nothing. Any thread.
//
// The server gets the ID, not the request: after a late answer the request's
// address may belong to another one.
class PendingSyncs {
public:
    struct Sync {
        fuse_req_t request = nullptr;
        // Of the file. The kernel holds both until the reply. Null if it was not sent.
        fuse_ino_t inode = 0;
        FileHandle* handle = nullptr;
    } __attribute__((aligned(32)));

    std::uint64_t Add(fuse_req_t request)
    {
        const std::scoped_lock lock(_mutex);
        _requests.emplace(++_lastId, Sync { .request = request });
        return _lastId;
    }

    // No request if it has its reply.
    [[nodiscard]] Sync Take(std::uint64_t syncId)
    {
        const std::scoped_lock lock(_mutex);
        const auto node = _requests.extract(syncId);
        return node.empty() ? Sync {} : node.mapped();
    }

    // It is going to the server. False if it has its reply: then the handle may be closed.
    [[nodiscard]] bool NoteSent(std::uint64_t syncId, fuse_ino_t inode, FileHandle* handle)
    {
        const std::scoped_lock lock(_mutex);
        const auto sync = _requests.find(syncId);
        if (sync == _requests.end()) {
            return false;
        }
        sync->second.inode = inode;
        sync->second.handle = handle;
        return true;
    }

    [[nodiscard]] std::vector<fuse_req_t> TakeAll()
    {
        const std::scoped_lock lock(_mutex);
        std::vector<fuse_req_t> requests;
        requests.reserve(_requests.size());
        for (const auto& [syncId, sync] : _requests) {
            requests.push_back(sync.request);
        }
        _requests.clear();
        return requests;
    }

private:
    std::mutex _mutex;
    std::unordered_map<std::uint64_t, Sync> _requests;
    std::uint64_t _lastId = 0;
};

} // namespace FastTransport::FileSystem
