#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <memory>

#include "CacheTreeJob.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Confirms a write that had to wait (UnsyncedChanges). On the Leaf's
// cacheTreeQueue shard, after the write's ApplyWriteToCacheJob.
class ReplyWriteJob : public CacheTreeJob {
public:
    ReplyWriteJob(std::shared_ptr<FileSystem::Leaf> leaf, FileSystem::UnsyncedChanges::Reply reply);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] fuse_ino_t GetInode() const noexcept override;

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    FileSystem::UnsyncedChanges::Reply _reply;
};

} // namespace FastTransport::TaskQueue
