#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <sys/types.h>
#include <vector>

#include "CacheTreeJob.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Puts the data of a write into the Leaf's block cache (Leaf::ApplyWriteToCache)
// before the write is sent to the server. Scheduled before the RequestWriteJob,
// so it runs on the Leaf's cacheTreeQueue shard ahead of the reply's
// ResizeLeafCacheJob, which ends the write there (Leaf::FinishWrite).
class ApplyWriteToCacheJob : public CacheTreeJob {
public:
    ApplyWriteToCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, off_t offset, std::shared_ptr<const std::vector<std::byte>> data);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] fuse_ino_t GetInode() const noexcept override { return _clientInode; }

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    fuse_ino_t _clientInode;
    off_t _offset;
    std::shared_ptr<const std::vector<std::byte>> _data;
};

} // namespace FastTransport::TaskQueue
