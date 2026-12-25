#pragma once

#include <cstddef>
#include <cstdint>

#include "CacheTreeJob.hpp"
#include "FileTree.hpp"

namespace FastTransport::TaskQueue {

// Brings the cache back under its limit. The least recently used files go
// first, also those of other shards: the job goes on there.
class EvictCacheJob : public CacheTreeJob {
public:
    using Store = FileSystem::CacheIndex::Store;

    explicit EvictCacheJob(Store store, std::size_t shard);
    // On the thread of `shard`: begins there.
    static void Run(ITaskScheduler& scheduler, FileTree& tree, Store store, std::size_t shard);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    // Any inode of the shard.
    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _inode; }

private:
    // Returns whether there was something to free.
    bool FreeOne(ITaskScheduler& scheduler, FileTree& tree) const;

    // The files in use change all the time: gives up instead of going round. The
    // next block that arrives begins again.
    static constexpr int MaxMoves = 2 * static_cast<int>(FileSystem::CacheIndex::ShardCount);

    Store _store;
    std::size_t _shard;
    std::uint64_t _inode;
    // They have only what is being read.
    FileSystem::CacheIndex::Shards _skipped;
    int _moves = 0;
};

} // namespace FastTransport::TaskQueue
