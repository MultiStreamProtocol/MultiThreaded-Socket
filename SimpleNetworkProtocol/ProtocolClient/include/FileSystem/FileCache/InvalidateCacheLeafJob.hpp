#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <memory>

#include "CacheTreeJob.hpp"

namespace FastTransport::FileSystem {
class Leaf;
class FuseNotifier;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Clears a Leaf's block cache and queues a FUSE kernel notification to evict
// its page cache (via FuseNotifier — never inline, see FuseNotifier.hpp).
// Runs on the shard of _cacheTreeQueues (same thread as all other Leaf data operations) so no
// mutex is needed on BlockCache::_data.
//
// Lifetime: holds the Leaf alive via a shared_ptr for the duration of the job —
// the dispatch hop from _mainQueue to the cacheTreeQueue shard cannot let the
// Leaf disappear, regardless of whether RemoveChild on _mainQueue drops the
// parent's shared_ptr in between. This avoids re-querying _serverInodeIndex
// (which would race with _mainQueue mutations) and avoids touching nlookup
// (which would force _selfPin into multi-threaded territory).
class InvalidateCacheLeafJob : public CacheTreeJob {
public:
    InvalidateCacheLeafJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, FileSystem::FuseNotifier* notifier);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] fuse_ino_t GetInode() const noexcept override { return _clientInode; }

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    fuse_ino_t _clientInode;
    FileSystem::FuseNotifier* _notifier;
};

} // namespace FastTransport::TaskQueue
