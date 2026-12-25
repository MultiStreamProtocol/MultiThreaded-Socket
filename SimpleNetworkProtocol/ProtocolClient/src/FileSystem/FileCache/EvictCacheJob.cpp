#include "EvictCacheJob.hpp"

#include <Tracy.hpp>
#include <cstddef>
#include <memory>
#include <stop_token>
#include <utility>

#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "WriteFileCacheJob.hpp"

namespace FastTransport::TaskQueue {

EvictCacheJob::EvictCacheJob(Store store, std::size_t shard)
    : _store(store)
    , _shard(shard)
    , _inode(FileSystem::CacheIndex::InodeOfShard(shard))
{
}

void EvictCacheJob::Run(ITaskScheduler& scheduler, FileTree& tree, Store store, std::size_t shard)
{
    if (store == Store::Memory ? tree.GetCache().NeedsEviction() : tree.GetCache().NeedsDiskEviction()) {
        EvictCacheJob(store, shard).ExecuteCachedTree(scheduler, {}, tree);
    }
}

void EvictCacheJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    ZoneScopedN("EvictCacheJob::ExecuteCachedTree");
    while (_store == Store::Memory ? tree.GetCache().NeedsEviction() : tree.GetCache().NeedsDiskEviction()) {
        const auto oldest = tree.GetCache().GetOldestShard(_store, _skipped);
        if (!oldest) {
            return;
        }
        if (*oldest != _shard) {
            if (_moves < MaxMoves) {
                auto next = std::make_unique<EvictCacheJob>(_store, *oldest);
                next->_skipped = _skipped;
                next->_moves = _moves + 1;
                scheduler.ScheduleCacheTreeJob(std::move(next));
            }
            return;
        }
        if (!FreeOne(scheduler, tree)) {
            _skipped.set(_shard);
        }
    }
}

bool EvictCacheJob::FreeOne(ITaskScheduler& scheduler, FileTree& tree) const
{
    if (_store == Store::Disk) {
        return tree.GetCache().FreeDiskBlock(_shard);
    }
    auto [inode, offset, size, data, leaf, eviction] = tree.GetCache().GetFreeData(_shard);
    if (data.empty()) {
        return false;
    }
    scheduler.ScheduleCacheTreeJob(std::make_unique<FileCache::WriteFileCacheJob>(inode, size, offset, std::move(data), std::move(leaf), eviction));
    return true;
}

} // namespace FastTransport::TaskQueue
