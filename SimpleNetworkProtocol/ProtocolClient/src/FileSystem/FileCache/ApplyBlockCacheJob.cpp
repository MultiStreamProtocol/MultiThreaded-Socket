#include "ApplyBlockCacheJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <utility>

#include "EvictCacheJob.hpp"
#include "FileCache/FuseReplyBufVec.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "FileTree.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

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
    auto& blocks = leaf.Blocks();
    const auto pin = blocks.FinishFetch();
    const auto stale = blocks.TakeStaleFetch(blockIndex);

    if (!stale && _request == nullptr && blocks.HasWrittenRanges(blockIndex)) {
        MergeWithWrites(leaf, blockIndex, readed);
        scheduler.ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(_data)));
        return;
    }
    if (_request == nullptr && (_skipped != 0 || std::cmp_less(_size, FileSystem::Leaf::BlockSize))) {
        // Only a part was asked for (BlockCache::GetMissing), and the rest was
        // dropped meanwhile: of no use alone.
        blocks.NoteNoData(blockIndex);
        for (auto& pendingJob : blocks.TakePendingJobs(blockIndex)) {
            pendingJob->Execute();
        }
        scheduler.ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(_data)));
        return;
    }

    auto freePackets = tree.GetCache().AddData(leaf, _offset + _skipped, readed, std::move(_data));

    if (_request != nullptr) {
        auto bufView = tree.GetData(_inode, _offset, replySize);
        auto buffVector = FileSystem::FileCache::buildPinnedBufVec(std::move(bufView));
        TRACER() << "reply replySize=" << replySize << " buffCount=" << buffVector->count;
        FUSE_REPLY_SHUTDOWN(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(_request), buffVector.get()));
    }

    auto pendingJobs = blocks.TakePendingJobs(blockIndex);
    if (stale) {
        // The file changed while the block was on its way. The reads that
        // waited before that take it now, the later ones fetch it again.
        for (size_t i = 0; i < std::min(*stale, pendingJobs.size()); ++i) {
            pendingJobs[i]->ExecuteNow(tree);
        }
        freePackets.splice(tree.GetCache().DropBlock(leaf, blockIndex));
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

    EvictCacheJob::Run(scheduler, tree, EvictCacheJob::Store::Memory, FileSystem::CacheIndex::ShardForInode(_inode));

    if (!freePackets.empty()) {
        scheduler.ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
    }
}

void ApplyBlockCacheJob::MergeWithWrites(FileSystem::Leaf& leaf, std::size_t blockIndex, std::size_t size)
{
    const auto [result, end] = leaf.Blocks().MergeBlock(blockIndex, _offset + _skipped, size, _data);
    for (auto& pendingJob : leaf.Blocks().TakePendingJobs(blockIndex)) {
        if (result == FileSystem::BlockCache::Merge::EndsEarly) {
            pendingJob->Eof(end);
        } else {
            // From the cache file, or it fetches the block again.
            pendingJob->Execute();
        }
    }
}

} // namespace FastTransport::TaskQueue
