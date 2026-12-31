#include "ResizeLeafCacheJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <utility>

#include "FuseNotifier.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResizeLeafCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResizeLeafCacheJob::ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, Written written, FileSystem::WaitingRequest request, Reply reply)
    : _leaf(std::move(leaf))
    , _clientInode(clientInode)
    , _size(size)
    , _written(written)
    , _request(std::move(request))
    , _reply(std::move(reply))
{
}

ResizeLeafCacheJob::ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, OwnTruncate /*truncate*/, FileSystem::WaitingRequest request, Reply reply)
    : ResizeLeafCacheJob(std::move(leaf), clientInode, size, Written {}, std::move(request), std::move(reply))
{
    _ownTruncate = true;
}

ResizeLeafCacheJob::ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, ForeignChange change, FileSystem::WaitingRequest request, Reply reply)
    : ResizeLeafCacheJob(std::move(leaf), clientInode, size, Written {}, std::move(request), std::move(reply))
{
    _foreignChange = change;
}

ResizeLeafCacheJob::ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, Replaced replaced, FileSystem::WaitingRequest request, Reply reply)
    : ResizeLeafCacheJob(std::move(leaf), clientInode, size, Written {}, std::move(request), std::move(reply))
{
    _replaced = replaced;
}

void ResizeLeafCacheJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    ZoneScopedN("ResizeLeafCacheJob::ExecuteCachedTree");
    TRACER() << "inode: " << _clientInode << " size: " << _size;
    auto& cache = tree.GetCache();
    auto& leaf = GetLeaf(_clientInode, tree);
    if (_foreignChange) {
        auto dropped = cache.InvalidateData(leaf);
        if (!dropped.empty()) {
            scheduler.ReturnFreeRecvPackets(std::move(dropped));
        }
    }
    FileSystem::CacheIndex::Data freePackets;
    if (_written.length > 0) {
        freePackets = cache.FinishWrite(leaf, _written.offset, _written.length, _written.failed, _size);
    } else if (const auto replaced = _replaced) {
        freePackets = cache.ReplaceRange(leaf, replaced->offset, replaced->length, _size);
    } else if (_ownTruncate) {
        freePackets = cache.TruncateData(leaf, _size);
    } else {
        freePackets = cache.ResizeData(leaf, _size);
    }
    if (!freePackets.empty()) {
        scheduler.ReturnFreeRecvPackets(std::move(freePackets));
    }
    if (_foreignChange && _foreignChange->notifier != nullptr) {
        // With the new size: the kernel may ask at once.
        _foreignChange->notifier->InvalidateInode(_clientInode);
    }
    if (_written.failed && _written.notifier != nullptr) {
        _written.notifier->InvalidateInode(_clientInode);
    }
    FUSE_ASSERT_REPLY(_reply(FUSE_UNTRACK(_request)));
}

} // namespace FastTransport::TaskQueue
