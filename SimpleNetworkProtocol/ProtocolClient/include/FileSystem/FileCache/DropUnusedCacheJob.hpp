#pragma once

#include <cstddef>
#include <cstdint>

#include "CacheTreeJob.hpp"

namespace FastTransport::TaskQueue {

// Drops the cached data of one shard's files that were not used for
// FileTree::GetDataLifetime. ClientTaskScheduler runs it now and then.
class DropUnusedCacheJob : public CacheTreeJob {
public:
    explicit DropUnusedCacheJob(std::size_t shard);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    // Any inode of the shard.
    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _inode; }

private:
    std::size_t _shard;
    std::uint64_t _inode = 0;
};

} // namespace FastTransport::TaskQueue
