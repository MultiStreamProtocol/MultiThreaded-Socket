#include "EofBlockCacheJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstddef>
#include <memory>
#include <utility>

#include "FileCache/FuseReplyBufVec.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "IPacket.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "PieceStatus.hpp"

#define TRACER() TRACE_LOGGER() << "[EofBlockCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

EofBlockCacheJob::EofBlockCacheJob(fuse_req_t request, fuse_ino_t inode, off_t offset, off_t skipped)
    : _request(request)
    , _inode(inode)
    , _offset(offset)
    , _skipped(skipped)
{
}

EofBlockCacheJob::~EofBlockCacheJob() // NOLINT(bugprone-exception-escape)
{
    if (_request != nullptr) {
        LOGGER() << "EofBlockCacheJob destroyed without executing, replying EIO to unblock client";
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(std::exchange(_request, nullptr)), EIO));
    }
}

void EofBlockCacheJob::ExecuteCachedTree(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& tree)
{
    ZoneScopedN("EofBlockCacheJob::ExecuteCachedTree");
    const off_t eofOffset = _offset + _skipped;
    const size_t blockIndex = static_cast<size_t>(eofOffset) / static_cast<size_t>(Leaf::BlockSize);
    TRACER() << "inode=" << _inode << " blockIndex=" << blockIndex << " eofOffset=" << eofOffset;

    if (_request != nullptr && _skipped == 0) {
        FUSE_REPLY_SHUTDOWN(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), nullptr, 0));
    } else if (_request != nullptr) {
        // Only the `skipped` bytes the client already had lie before EOF.
        const auto buffVector = FileSystem::FileCache::buildPinnedBufVec(tree.GetData(_inode, _offset, static_cast<size_t>(_skipped)));
        FUSE_REPLY_SHUTDOWN(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(std::exchange(_request, nullptr)), buffVector.get()));
    }

    auto& blocks = GetLeaf(_inode, tree).Blocks();
    const auto fetch = blocks.FinishFetch(blockIndex);
    // A read that waits while the client's own writes to the block are on their way
    // asks again. After that the file ends where the written bytes do, if there is
    // no gap before them: it shrank.
    bool again = blocks.HasWrittenRanges(blockIndex);
    off_t end = eofOffset;
    if (again && !fetch.stale && !blocks.HasPendingWrite(blockIndex)) {
        Protocol::IPacket::List none;
        const auto [result, endOfData] = blocks.MergeBlock(blockIndex, eofOffset, 0, _offset + Leaf::BlockSize, none);
        if (result == FileSystem::BlockCache::Merge::EndsEarly) {
            again = false;
            end = endOfData;
        }
    }
    const auto goOn = [end](const FileSystem::BlockFetches::Reads& reads, bool askAgain) {
        for (const auto& read : reads) {
            if (askAgain) {
                read->Execute();
            } else {
                read->Eof(end);
            }
        }
    };
    goOn(fetch.readsBefore, again);
    // So does one that came after a change of the file: it may have grown since
    // the server answered.
    goOn(fetch.reads, again || fetch.stale);
}

} // namespace FastTransport::TaskQueue
