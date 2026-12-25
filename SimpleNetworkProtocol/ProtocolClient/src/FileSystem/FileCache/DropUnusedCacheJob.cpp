#include "DropUnusedCacheJob.hpp"
#include <Tracy.hpp>

#include <chrono>
#include <cstddef>
#include <memory>
#include <stop_token>
#include <utility>

#include "FileTree.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "ITaskScheduler.hpp"

namespace FastTransport::TaskQueue {

DropUnusedCacheJob::DropUnusedCacheJob(std::size_t shard)
    : _shard(shard)
    , _inode(FileSystem::CacheIndex::InodeOfShard(shard))
{
}

void DropUnusedCacheJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    ZoneScopedN("DropUnusedCacheJob::ExecuteCachedTree");
    auto freePackets = tree.GetCache().DropUnused(_shard, std::chrono::steady_clock::now());
    if (!freePackets.empty()) {
        scheduler.ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
    }
}

} // namespace FastTransport::TaskQueue
