#include "InvalidateCacheLeafJob.hpp"

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <utility>

#include "FileTree.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "FuseNotifier.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"

namespace FastTransport::TaskQueue {

InvalidateCacheLeafJob::InvalidateCacheLeafJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, FileSystem::FuseNotifier* notifier)
    : _leaf(std::move(leaf))
    , _clientInode(clientInode)
    , _notifier(notifier)
{
}

void InvalidateCacheLeafJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    // _leaf shared_ptr keeps the Leaf alive for the duration of this job,
    // so RemoveChild on _mainQueue dropping the parent's shared_ptr in the
    // meantime cannot free us. Touch only the data-cache state which is
    // shard-affine on this cacheTreeQueue worker.
    auto freePackets = tree.GetCache().InvalidateData(GetLeaf(_clientInode, tree));
    if (!freePackets.empty()) {
        scheduler.ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
    }
    if (_notifier != nullptr) {
        _notifier->InvalidateInode(_clientInode);
    }
}

} // namespace FastTransport::TaskQueue
