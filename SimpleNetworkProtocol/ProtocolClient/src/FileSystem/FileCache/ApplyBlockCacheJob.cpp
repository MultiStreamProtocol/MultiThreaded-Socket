#include "ApplyBlockCacheJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <utility>

#include "FileCache/FuseReplyBufVec.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "FileTree.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "WriteFileCacheJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ApplyBlockCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ApplyBlockCacheJob::ApplyBlockCacheJob(fuse_req_t request, fuse_ino_t inode,
    size_t size, off_t offset, off_t skipped, Message&& data)
    : _request(request)
    , _inode(inode)
    , _size(size)
    , _offset(offset)
    , _skipped(skipped)
    , _data(std::move(data))
{
}

void ApplyBlockCacheJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    ZoneScopedN("ApplyBlockCacheJob::ExecuteCachedTree");

    const size_t readed = _data.empty()
        ? 0
        : ((_data.size() - 1) * _data.front()->GetPayload().size()) + _data.back()->GetPayload().size();
    const size_t replySize = std::min(readed + static_cast<size_t>(_skipped), _size);

    TRACER() << "inode=" << _inode
             << " offset=" << _offset
             << " skipped=" << _skipped
             << " readed=" << readed
             << " replySize=" << replySize;

    const size_t blockIndex = static_cast<size_t>(_offset + _skipped) / static_cast<size_t>(FileSystem::Leaf::BlockSize);
    auto& leaf = GetLeaf(_inode, tree);
    const auto pin = leaf.FinishFetch();
    const auto stale = leaf.TakeStaleFetch(blockIndex);

    auto freePackets = tree.AddData(_inode, _offset + _skipped, readed, std::move(_data));

    if (_request != nullptr) {
        auto bufView = tree.GetData(_inode, _offset, replySize);
        auto buffVector = FileSystem::FileCache::buildPinnedBufVec(std::move(bufView));
        TRACER() << "reply replySize=" << replySize << " buffCount=" << buffVector->count;
        FUSE_ASSERT_REPLY(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(_request), buffVector.get()));
    }

    auto pendingJobs = leaf.TakePendingJobs(blockIndex);
    if (stale) {
        // The file changed while the block was on its way. The reads that
        // waited before that take it now, the later ones fetch it again.
        for (size_t i = 0; i < std::min(*stale, pendingJobs.size()); ++i) {
            pendingJobs[i]->ExecuteNow(tree);
        }
        freePackets.splice(tree.DropBlock(_inode, blockIndex));
        pendingJobs.erase(pendingJobs.begin(), pendingJobs.begin() + static_cast<std::ptrdiff_t>(std::min(*stale, pendingJobs.size())));
    }
    // The server's file ends in this block, before the size the client knows:
    // it shrank. The reads end there too.
    const auto endOffset = _offset + _skipped + static_cast<off_t>(readed);
    const bool endsEarly = readed < static_cast<size_t>(FileSystem::Leaf::BlockSize) && std::cmp_less(endOffset, leaf.GetSize());
    for (auto& pendingJob : pendingJobs) {
        if (endsEarly && !stale) {
            pendingJob->Eof(endOffset);
        } else {
            pendingJob->Execute();
        }
    }
    // A write to this block may not have reached the server when it read the
    // block: it is dropped when the write ends (see Leaf::ApplyWriteToCache).
    leaf.NoteBlockArrived(blockIndex);

    const size_t shardIdx = FileSystem::FileTree::ShardForInode(_inode);
    while (tree.NeedsEviction()) {
        auto [evictInode, evictOffset, evictSize, evictData, evictLeaf] = tree.GetFreeData(shardIdx);
        if (evictData.empty()) {
            break;
        }
        scheduler.Schedule(std::make_unique<FileCache::WriteFileCacheJob>(
            evictInode, evictSize, evictOffset, std::move(evictData), std::move(evictLeaf)));
    }

    if (!freePackets.empty()) {
        scheduler.ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
    }
}

} // namespace FastTransport::TaskQueue
