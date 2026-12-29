#include "ApplyWriteToCacheJob.hpp"

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <utility>

#include "EvictCacheJob.hpp"
#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "SharedPackets.hpp"

namespace FastTransport::TaskQueue {

ApplyWriteToCacheJob::ApplyWriteToCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, off_t offset, Protocol::SharedPackets::Ptr data, FuseNetworkJob::Placer placer)
    : _leaf(std::move(leaf))
    , _clientInode(clientInode)
    , _offset(offset)
    , _data(std::move(data))
    , _placer(std::move(placer))
{
}

void ApplyWriteToCacheJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    auto [freePackets, file] = tree.GetCache().ApplyWriteToCache(GetLeaf(_clientInode, tree), _offset, _data->GetData());
    if (!freePackets.empty()) {
        scheduler.ReturnFreeRecvPackets(std::move(freePackets));
    }
    if (_placer) {
        _placer(std::move(file), _offset);
    }
    // The packets may be needed by others that wait.
    _data.reset();
    EvictCacheJob::Run(scheduler, tree, EvictCacheJob::Store::Disk, FileSystem::CacheIndex::ShardForInode(_clientInode));
}

} // namespace FastTransport::TaskQueue
