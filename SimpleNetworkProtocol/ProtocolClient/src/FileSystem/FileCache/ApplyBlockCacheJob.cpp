#include "ApplyBlockCacheJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <utility>

#include "EvictCacheJob.hpp"
#include "FetchAhead.hpp"
#include "FileCache/FuseReplyBufVec.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "IPendingJob.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ApplyBlockCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ApplyBlockCacheJob::ApplyBlockCacheJob(FileSystem::WaitingRequest request, fuse_ino_t inode,
    size_t size, off_t offset, off_t skipped, Message&& data)
    : _request(std::move(request))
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

    auto& leaf = GetLeaf(_inode, tree);
    const auto pin = leaf.weak_from_this().lock(); // the last answer lets go of it
    Apply(leaf, scheduler, tree);

    // A reader that waits for a lost packet does not ask for more itself.
    auto& blocks = leaf.Blocks();
    if (const auto waitsFor = blocks.GetReadAhead().TakeWidened()) {
        if (const auto* const read = blocks.GetPendingJob(*waitsFor); read != nullptr) {
            FileCache::FetchAhead(leaf, *waitsFor, read->GetRemoteFile(), tree, scheduler);
        }
    }
}

void ApplyBlockCacheJob::Apply(FileSystem::Leaf& leaf, ITaskScheduler& scheduler, FileTree& tree)
{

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
    auto& blocks = leaf.Blocks();
    auto fetch = blocks.FinishFetch(blockIndex);

    // Only a part was asked for: BlockCache::GetMissing, GetNeeded.
    const bool isPart = _request == nullptr && (_skipped != 0 || std::cmp_less(_size, FileSystem::Leaf::BlockSize));
    if (!fetch.stale && (isPart || (_request == nullptr && blocks.HasWrittenRanges(blockIndex)))) {
        if (!fetch.nextChanged) {
            blocks.KeepTail(blockIndex, _offset + _skipped, readed, _data);
        }
        MergePart(leaf, blockIndex, readed, fetch.reads);
        EvictCacheJob::Run(scheduler, tree, EvictCacheJob::Store::Disk, FileSystem::CacheIndex::ShardForInode(_inode));
        scheduler.ReturnFreeRecvPackets(std::move(_data));
        return;
    }
    if (isPart) {
        // The block was dropped meanwhile.
        for (const auto& pendingJob : FileSystem::BlockFetches::TakeAllReads(fetch)) {
            pendingJob->Execute();
        }
        scheduler.ReturnFreeRecvPackets(std::move(_data));
        return;
    }

    // The server fills the last packet: it may go on into the next block.
    const size_t blockBytes = std::min(readed, static_cast<size_t>(FileSystem::Leaf::BlockSize));
    auto freePackets = tree.GetCache().AddData(leaf, _offset + _skipped, blockBytes, std::move(_data));

    if (_request != nullptr) {
        auto bufView = tree.GetData(_inode, _offset, replySize);
        auto buffVector = FileSystem::FileCache::buildPinnedBufVec(std::move(bufView));
        TRACER() << "reply replySize=" << replySize << " buffCount=" << buffVector->count;
        FUSE_REPLY_SHUTDOWN(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(_request), buffVector.get()));
    }

    if (fetch.stale) {
        // The file changed while the block was on its way. The reads that
        // waited before that take it now, the later ones fetch it again.
        for (const auto& pendingJob : fetch.readsBefore) {
            pendingJob->ExecuteNow(tree);
        }
        freePackets.splice(tree.GetCache().DropBlock(leaf, blockIndex));
    }
    // The server's file ends in this block, before the size the client knows:
    // it shrank. The reads end there too.
    const auto endOffset = _offset + _skipped + static_cast<off_t>(readed);
    const bool endsEarly = readed < static_cast<size_t>(FileSystem::Leaf::BlockSize) && std::cmp_less(endOffset, leaf.GetSize());
    for (const auto& pendingJob : fetch.reads) {
        if (endsEarly && !fetch.stale) {
            pendingJob->Eof(endOffset);
        } else {
            pendingJob->Execute();
        }
    }

    EvictCacheJob::Run(scheduler, tree, EvictCacheJob::Store::Memory, FileSystem::CacheIndex::ShardForInode(_inode));

    if (!freePackets.empty()) {
        scheduler.ReturnFreeRecvPackets(std::move(freePackets));
    }
}

void ApplyBlockCacheJob::MergePart(FileSystem::Leaf& leaf, std::size_t blockIndex, std::size_t size, const FileSystem::BlockFetches::Reads& reads)
{
    const auto [result, end] = leaf.Blocks().MergeBlock(blockIndex, _offset + _skipped, size, _offset + static_cast<off_t>(_size), _data);
    for (const auto& pendingJob : reads) {
        if (result == FileSystem::BlockCache::Merge::EndsEarly) {
            pendingJob->Eof(end);
        } else {
            // From the cache file, or it fetches the block again.
            pendingJob->Execute();
        }
    }
}

} // namespace FastTransport::TaskQueue
