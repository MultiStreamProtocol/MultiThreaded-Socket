#include "EofBlockCacheJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstddef>
#include <utility>

#include "FileCache/FuseReplyBufVec.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "PieceStatus.hpp"

#define TRACER() LOGGER() << "[EofBlockCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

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
        FUSE_ASSERT_REPLY(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), nullptr, 0));
    } else if (_request != nullptr) {
        // Only the `skipped` bytes the client already had lie before EOF.
        auto buffVector = FileSystem::FileCache::buildPinnedBufVec(tree.GetData(_inode, _offset, static_cast<size_t>(_skipped)));
        FUSE_ASSERT_REPLY(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(std::exchange(_request, nullptr)), buffVector.get()));
    }

    auto& leaf = GetLeaf(_inode, tree);
    if (leaf.GetPiecesStatus()->GetStatus(blockIndex) == FileSystem::PieceStatus::InFlight) {
        leaf.GetPiecesStatus()->SetStatus(blockIndex, FileSystem::PieceStatus::NotFound);
    }

    for (auto& pendingJob : leaf.TakePendingJobs(blockIndex)) {
        pendingJob->Eof(eofOffset);
    }
}

} // namespace FastTransport::TaskQueue
