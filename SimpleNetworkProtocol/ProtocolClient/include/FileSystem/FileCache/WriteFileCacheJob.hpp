#pragma once

#include <cstdint>
#include <memory>

#include "CacheTreeJob.hpp"
#include "IPacket.hpp"

namespace FastTransport::FileCache {
// Moves a block that left the memory to the Leaf's cache file. A disk thread
// writes it (StoreBlockJob); then the block is OnDisk, and the reads that waited
// for it go on (StoredBlockCacheJob).
class WriteFileCacheJob : public TaskQueue::CacheTreeJob {
public:
    using Message = Protocol::IPacket::List;

    // `eviction` is the block's (BlockCache::FinishEviction). `leaf` keeps the Leaf alive until the block is written; needed when size != 0.
    WriteFileCacheJob(std::uint64_t inode, size_t size, off_t offset, Message&& data, std::shared_ptr<FileSystem::Leaf> leaf, std::uint64_t eviction);
    void ExecuteCachedTree(TaskQueue::ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;

    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _inode; }

private:
    std::uint64_t _inode;
    size_t _size;
    off_t _offset;
    Message _data;
    std::shared_ptr<FileSystem::Leaf> _leaf;
    std::uint64_t _eviction;
};
} // namespace FastTransport::FileCache
