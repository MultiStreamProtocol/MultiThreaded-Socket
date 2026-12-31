#include "FetchAhead.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <sys/types.h>
#include <utility>

#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "PieceStatus.hpp"
#include "ReadAhead.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestReadFileJob.hpp"

namespace FastTransport::FileCache {

void RequestBlock(FileSystem::Leaf& leaf, std::size_t blockIndex, std::pair<off_t, off_t> range, FileSystem::RemoteFileId remoteFile, TaskQueue::ITaskScheduler& scheduler)
{
    const auto blockOffset = static_cast<off_t>(blockIndex * static_cast<std::size_t>(FileSystem::Leaf::BlockSize));
    const auto [begin, end] = range;
    const auto size = static_cast<std::size_t>(end - blockOffset);
    const off_t skipped = begin - blockOffset;
    const auto fetchId = leaf.GetTree()->GetCache().AddFetch(leaf, size, blockOffset, skipped);
    scheduler.Schedule(std::make_unique<TaskQueue::RequestReadFileJob>(fetchId, leaf.shared_from_this(), size, blockOffset, skipped, remoteFile));
}

void FetchAhead(FileSystem::Leaf& leaf, std::size_t blockIndex, FileSystem::RemoteFileId remoteFile, const FileSystem::FileTree& tree, TaskQueue::ITaskScheduler& scheduler)
{
    ZoneScopedN("FetchAhead");
    auto& blocks = leaf.Blocks();
    const int maxFetches = tree.GetCache().GetMaxFetches();
    const std::size_t ahead = std::min(blocks.GetReadAhead().GetBlocks(), static_cast<std::size_t>(maxFetches));
    bool begun = false;
    for (std::size_t i = 1; i <= ahead && tree.GetCache().GetFetches() < maxFetches; i++) {
        const std::size_t index = blockIndex + i;
        if (index * static_cast<std::size_t>(FileSystem::Leaf::BlockSize) >= leaf.GetSize()) {
            break;
        }
        const auto missing = blocks.GetMissing(index);
        if (missing.first == missing.second || blocks.GetStatus(index) != FileSystem::PieceStatus::NotFound) {
            continue;
        }
        if (!begun && i + FileSystem::ReadAhead::Step > ahead + 1) {
            // All before it are there or on their way.
            break;
        }
        begun = true;
        if (blocks.SetInFlight(index)) {
            RequestBlock(leaf, index, missing, remoteFile, scheduler);
        }
    }
}

} // namespace FastTransport::FileCache
