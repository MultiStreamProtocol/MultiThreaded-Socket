#include "StoredBlockCacheJob.hpp"

#include <Tracy.hpp>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stop_token>
#include <utility>

#include "EvictCacheJob.hpp"
#include "FileTree.hpp"
#include "IPendingJob.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "PieceStatus.hpp"

namespace FastTransport::FileCache {

StoredBlockCacheJob::StoredBlockCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, std::uint64_t inode, std::size_t blockIndex, std::uint64_t eviction, bool written)
    : _leaf(std::move(leaf))
    , _inode(inode)
    , _blockIndex(blockIndex)
    , _eviction(eviction)
    , _written(written)
{
}

void StoredBlockCacheJob::ExecuteCachedTree(TaskQueue::ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    ZoneScopedN("StoredBlockCacheJob::ExecuteCachedTree");
    // After a failed write the block stays NotFound: it is fetched again instead
    // of served from a bad cache file.
    if (_leaf->FinishStore(_blockIndex, _eviction) && _written) {
        _leaf->GetPiecesStatus()->SetStatus(_blockIndex, FileSystem::PieceStatus::OnDisk);
    }
    RunWaiting(*_leaf, _blockIndex);
    TaskQueue::EvictCacheJob::Run(scheduler, tree, TaskQueue::EvictCacheJob::Store::Disk, FileTree::ShardForInode(_inode));
}

void StoredBlockCacheJob::RunWaiting(FileSystem::Leaf& leaf, std::size_t blockIndex)
{
    const auto& status = *leaf.GetPiecesStatus();
    if (blockIndex < status.Size() && status.GetStatus(blockIndex) == FileSystem::PieceStatus::InFlight) {
        return;
    }
    for (const auto& job : leaf.TakePendingJobs(blockIndex)) {
        job->Execute();
    }
}

} // namespace FastTransport::FileCache
