#include "ApplyWriteToCacheJob.hpp"

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <span>
#include <stop_token>
#include <utility>
#include <vector>

#include "FileTree.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::TaskQueue {

ApplyWriteToCacheJob::ApplyWriteToCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, off_t offset, std::shared_ptr<const std::vector<std::byte>> data, FileSystem::UnsyncedChanges::Reply reply)
    : _leaf(std::move(leaf))
    , _clientInode(clientInode)
    , _offset(offset)
    , _data(std::move(data))
    , _reply(std::move(reply))
{
}

void ApplyWriteToCacheJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    auto freePackets = tree.ApplyWriteToCache(_clientInode, _offset, std::span<const std::byte>(*_data));
    if (!freePackets.empty()) {
        scheduler.ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
    }
    if (_reply) {
        _reply(0);
    }
    const std::size_t shard = FileTree::ShardForInode(_clientInode);
    while (tree.NeedsDiskEviction() && tree.FreeDiskBlock(shard)) {
    }
}

} // namespace FastTransport::TaskQueue
