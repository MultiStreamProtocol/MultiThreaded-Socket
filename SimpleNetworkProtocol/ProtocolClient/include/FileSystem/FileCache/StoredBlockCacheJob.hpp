#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "CacheTreeJob.hpp"

namespace FastTransport::FileCache {

// A disk thread has written the block to the cache file, or failed to.
class StoredBlockCacheJob : public TaskQueue::CacheTreeJob {
public:
    StoredBlockCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, std::uint64_t inode, std::size_t blockIndex, std::uint64_t eviction, bool written);
    void ExecuteCachedTree(TaskQueue::ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _inode; }

    // The block is not on its way to the cache file any more: the reads that
    // waited for that look again, unless a fetch will wake them.
    static void RunWaiting(FileSystem::Leaf& leaf, std::size_t blockIndex);

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    std::uint64_t _inode;
    std::size_t _blockIndex;
    std::uint64_t _eviction;
    bool _written;
};

} // namespace FastTransport::FileCache
