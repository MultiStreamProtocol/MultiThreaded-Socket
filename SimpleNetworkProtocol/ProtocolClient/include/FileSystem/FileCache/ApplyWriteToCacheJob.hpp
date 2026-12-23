#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <sys/types.h>
#include <vector>

#include "CacheTreeJob.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Puts the data of a write into the Leaf's block cache (Leaf::ApplyWriteToCache)
// and then confirms the write, if `reply` is set: every read that follows runs
// after it on the Leaf's cacheTreeQueue shard. The server's answer ends the
// write there with a ResizeLeafCacheJob (Leaf::FinishWrite).
class ApplyWriteToCacheJob : public CacheTreeJob {
public:
    ApplyWriteToCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, off_t offset, std::shared_ptr<const std::vector<std::byte>> data, FileSystem::UnsyncedChanges::Reply reply);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] fuse_ino_t GetInode() const noexcept override { return _clientInode; }

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    fuse_ino_t _clientInode;
    off_t _offset;
    std::shared_ptr<const std::vector<std::byte>> _data;
    FileSystem::UnsyncedChanges::Reply _reply;
};

} // namespace FastTransport::TaskQueue
