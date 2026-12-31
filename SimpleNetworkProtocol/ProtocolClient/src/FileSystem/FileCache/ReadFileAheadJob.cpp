#include "ReadFileAheadJob.hpp"
#include <Tracy.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <stop_token>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "PieceStatus.hpp"
#include "RequestFileAheadJob.hpp"
#include "RequestReleaseAheadJob.hpp"

namespace FastTransport::TaskQueue {

ReadFileAheadJob::ReadFileAheadJob(std::shared_ptr<FileSystem::Leaf> leaf)
    : _leaf(std::move(leaf))
{
}

std::uint64_t ReadFileAheadJob::GetInode() const noexcept
{
    return FileInodeOf(*_leaf);
}

void ReadFileAheadJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree)
{
    ZoneScopedN("ReadFileAheadJob::ExecuteCachedTree");
    auto& blocks = _leaf->Blocks();
    // What the client wrote there is in the cache file: a read gets the rest.
    if (stop.stop_requested() || tree.GetCache().GetFetches() >= tree.GetCache().GetMaxFetches()
        || blocks.GetStatus(0) != FileSystem::PieceStatus::NotFound || blocks.HasWrittenRanges(0) || blocks.HasPendingWrite(0)
        || !blocks.SetInFlight(0)) {
        scheduler.Schedule(std::make_unique<RequestReleaseAheadJob>(_leaf));
        return;
    }
    const auto fetchId = tree.GetCache().AddFetch(*_leaf, static_cast<std::size_t>(Leaf::BlockSize), 0, 0);
    scheduler.Schedule(std::make_unique<RequestFileAheadJob>(_leaf, fetchId));
}

} // namespace FastTransport::TaskQueue
