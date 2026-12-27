#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <sys/types.h>

#include "CacheTreeJob.hpp"
#include "FuseNetworkJob.hpp"
#include "SharedPackets.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Puts the data of a write into the Leaf's block cache (BlockCache::ApplyWriteToCache)
// and tells the journal that it is there. Then confirms the write, if `reply` is set: every read that follows runs
// after it on the Leaf's cacheTreeQueue shard. The server's answer ends the
// write there with a ResizeLeafCacheJob (BlockCache::FinishWrite).
class ApplyWriteToCacheJob : public CacheTreeJob {
public:
    ApplyWriteToCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, off_t offset, Protocol::SharedPackets::Ptr data, FileSystem::UnsyncedChanges::Reply reply, FuseNetworkJob::Placer placer);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] fuse_ino_t GetInode() const noexcept override { return _clientInode; }

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    fuse_ino_t _clientInode;
    off_t _offset;
    Protocol::SharedPackets::Ptr _data;
    FileSystem::UnsyncedChanges::Reply _reply;
    FuseNetworkJob::Placer _placer;
};

} // namespace FastTransport::TaskQueue
