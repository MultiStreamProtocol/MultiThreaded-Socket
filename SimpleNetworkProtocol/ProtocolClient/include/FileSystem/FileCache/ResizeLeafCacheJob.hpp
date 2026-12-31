#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <optional>

#include "CacheTreeJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::FileSystem {
class Leaf;
class FuseNotifier;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// The file of a Leaf was written or changed size on the server: sets the
// Leaf's size, drops its cached data and only then replies to the FUSE
// request. It runs on the Leaf's cacheTreeQueue shard, the thread of every
// read of the Leaf, so a read that the kernel sends after this reply never
// sees the old data or the old size.
class ResizeLeafCacheJob : public CacheTreeJob {
public:
    using Reply = std::move_only_function<int(fuse_req_t)>;
    // The write this reply ends (BlockCache::FinishWrite); length 0 for a plain
    // size change (getattr, setattr).
    struct Written {
        off_t offset = 0;
        std::size_t length = 0;
        bool failed = false;
        // On failure: the kernel must drop what it cached of the write, too.
        FileSystem::FuseNotifier* notifier = nullptr;
    } __attribute__((aligned(32)));

    // The client's own truncate to `size` (BlockCache::Truncate).
    struct OwnTruncate { };

    // The server copied other bytes into the file (Leaf::ReplaceRange).
    struct Replaced {
        off_t offset = 0;
        std::size_t length = 0;
    } __attribute__((aligned(16)));

    // Someone else changed the file: none of the cached data can be trusted,
    // the kernel's (told through `notifier`, if any) included.
    struct ForeignChange {
        FileSystem::FuseNotifier* notifier = nullptr;
    };

    ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, Written written, FileSystem::WaitingRequest request, Reply reply);
    ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, OwnTruncate truncate, FileSystem::WaitingRequest request, Reply reply);
    ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, ForeignChange change, FileSystem::WaitingRequest request, Reply reply);
    ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, Replaced replaced, FileSystem::WaitingRequest request, Reply reply);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _clientInode; }

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    fuse_ino_t _clientInode;
    std::uintmax_t _size;
    Written _written;
    bool _ownTruncate = false;
    std::optional<ForeignChange> _foreignChange;
    std::optional<Replaced> _replaced;
    FileSystem::WaitingRequest _request;
    Reply _reply;
};

} // namespace FastTransport::TaskQueue
