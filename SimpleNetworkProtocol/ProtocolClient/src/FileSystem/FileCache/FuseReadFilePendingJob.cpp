#include "FuseReadFilePendingJob.hpp"

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <sys/types.h>
#include <utility>

#include "FileTree.hpp"
#include "FuseReadFileJob.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

namespace FastTransport::FileCache {

FuseReadFilePendingJob::FuseReadFilePendingJob(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset,
    FileSystem::RemoteFileId remoteFile, size_t arrivedBlockIndex, FileSystem::Leaf& leaf, TaskQueue::ITaskScheduler& scheduler)
    : _request(request)
    , _inode(inode)
    , _size(size)
    , _offset(offset)
    , _remoteFile(remoteFile)
    , _arrivedBlockIndex(arrivedBlockIndex)
    , _leaf(leaf)
    , _scheduler(scheduler)
{
}

void FuseReadFilePendingJob::Execute()
{
    const auto arrivedBlockOffset = static_cast<off_t>(_arrivedBlockIndex * static_cast<size_t>(FileSystem::Leaf::BlockSize));
    const size_t requestBlockIndex = static_cast<size_t>(_offset) / static_cast<size_t>(FileSystem::Leaf::BlockSize);
    const auto requestBlockOffset = static_cast<off_t>(requestBlockIndex * static_cast<size_t>(FileSystem::Leaf::BlockSize));
    auto arrivedPin = std::move(_leaf.get().Blocks().GetData(arrivedBlockOffset, static_cast<size_t>(FileSystem::Leaf::BlockSize)).pin);
    auto requestPin = std::move(_leaf.get().Blocks().GetData(requestBlockOffset, static_cast<size_t>(FileSystem::Leaf::BlockSize)).pin);
    // Null _request before passing it so Cancel() won't double-reply.
    auto job = std::make_unique<FuseReadFileJob>(std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile, std::move(arrivedPin), std::move(requestPin));
    job->SetRunsAgain();
    _scheduler.get().ScheduleCacheTreeJob(std::move(job));
}

void FuseReadFilePendingJob::ExecuteNow(FileSystem::FileTree& tree)
{
    FuseReadFileJob job(std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile);
    job.SetRunsAgain();
    job.ExecuteCachedTree(_scheduler.get(), {}, tree);
}

void FuseReadFilePendingJob::Cancel()
{
    if (_request != nullptr) {
        LOGGER() << "FuseReadFilePendingJob cancelled before execution, replying EIO to unblock client";
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(_request), EIO));
        _request = nullptr;
    }
}

void FuseReadFilePendingJob::Fail(int error)
{
    if (_request != nullptr) {
        LOGGER() << "FuseReadFilePendingJob: block fetch failed, error=" << error;
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(std::exchange(_request, nullptr)), error));
    }
}

void FuseReadFilePendingJob::Eof(off_t eofOffset)
{
    if (_request == nullptr) {
        return;
    }
    if (eofOffset <= _offset) {
        LOGGER() << "FuseReadFilePendingJob: read at or past server EOF " << eofOffset << ", replying 0 bytes";
        FUSE_REPLY_SHUTDOWN(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), nullptr, 0));
        return;
    }
    // Part of the read lies before EOF (in blocks before the awaited one):
    // run it again for just that part.
    const size_t sizeBeforeEof = std::min(_size, static_cast<size_t>(eofOffset - _offset));
    auto job = std::make_unique<FuseReadFileJob>(std::exchange(_request, nullptr), _inode, sizeBeforeEof, _offset, _remoteFile);
    job->SetRunsAgain();
    _scheduler.get().ScheduleCacheTreeJob(std::move(job));
}

} // namespace FastTransport::FileCache
