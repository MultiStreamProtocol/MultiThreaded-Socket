#include "FailBlockCacheJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstddef>

#include "Leaf.hpp"
#include "Logger.hpp"
#include "PieceStatus.hpp"

#define TRACER() TRACE_LOGGER() << "[FailBlockCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

FailBlockCacheJob::FailBlockCacheJob(fuse_ino_t inode, off_t offset, int error, FileSystem::RemoteFileId remoteFile)
    : _inode(inode)
    , _offset(offset)
    , _error(error)
    , _remoteFile(remoteFile)
{
}

void FailBlockCacheJob::ExecuteCachedTree(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& tree)
{
    ZoneScopedN("FailBlockCacheJob::ExecuteCachedTree");
    const size_t blockIndex = static_cast<size_t>(_offset) / static_cast<size_t>(Leaf::BlockSize);
    LOGGER() << "[FailBlockCacheJob] " << "inode=" << _inode << " blockIndex=" << blockIndex << " error=" << _error << " remoteFile=" << _remoteFile;

    auto& leaf = GetLeaf(_inode, tree);
    const auto pin = leaf.FinishFetch();
    (void)leaf.TakeStaleFetch(blockIndex); // no data came, stale or not
    if (leaf.GetPiecesStatus()->GetStatus(blockIndex) == FileSystem::PieceStatus::InFlight) {
        leaf.GetPiecesStatus()->SetStatus(blockIndex, FileSystem::PieceStatus::NotFound);
    }

    for (auto& pendingJob : leaf.TakePendingJobs(blockIndex)) {
        // The error may be the handle's: closed, or its open was refused.
        if (pendingJob->GetRemoteFile() != _remoteFile) {
            pendingJob->Execute();
        } else {
            pendingJob->Fail(_error);
        }
    }
}

} // namespace FastTransport::TaskQueue
