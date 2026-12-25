#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "CacheTreeJob.hpp"
#include "FileCache/Range.hpp"
#include "NativeFile.hpp"

namespace FastTransport::FileCache {

class FuseReadFileJob : public TaskQueue::CacheTreeJob {
public:
    FuseReadFileJob(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, FileSystem::RemoteFileId remoteFile);
    FuseReadFileJob(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, FileSystem::RemoteFileId remoteFile,
        FileSystem::FileCache::RangePin arrivedBlockPin, FileSystem::FileCache::RangePin requestBlockPin);
    ~FuseReadFileJob() override;
    FuseReadFileJob(const FuseReadFileJob&) = delete;
    FuseReadFileJob(FuseReadFileJob&&) = delete;
    FuseReadFileJob& operator=(const FuseReadFileJob&) = delete;
    FuseReadFileJob& operator=(FuseReadFileJob&&) = delete;
    // The read waited for a block: the Leaf has already noted it (BlockCache::NoteRead).
    void SetRunsAgain() noexcept { _runsAgain = true; }
    void ExecuteCachedTree(TaskQueue::ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _inode; }

private:
    void FetchBlock(FileSystem::Leaf& leaf, size_t blockIndex, FileTree& tree, TaskQueue::ITaskScheduler& scheduler);
    // Reads touching a Zero block (BlockCache::Truncate): replies with its zeros
    // and the cached bytes of the other block, or waits for that block. Returns
    // false, the Zero block made NotFound, when the other block's bytes are on
    // disk or only partly cached: the read then goes the usual way.
    bool ReplyZeros(FileSystem::Leaf& leaf, FileTree& tree, TaskQueue::ITaskScheduler& scheduler);
    void TriggerPrefetch(FileSystem::Leaf& leaf, size_t blockIndex, const FileTree& tree, TaskQueue::ITaskScheduler& scheduler);
    static FileSystem::NativeFile::Ptr OpenCacheFile(FileSystem::Leaf& leaf, size_t blockIndex, FileTree& tree);
    fuse_req_t _request;
    fuse_ino_t _inode;
    size_t _size;
    off_t _offset;
    FileSystem::RemoteFileId _remoteFile;
    // The read continues the previous one (BlockCache::NoteRead): read ahead.
    bool _sequential = false;
    bool _runsAgain = false;
    // Pins to prevent eviction before ExecuteCachedTree runs.
    // _arrivedBlockPin: the block that just arrived (triggered scheduling this job).
    // _requestBlockPin: the block containing _offset (may differ from arrived block).
    FileSystem::FileCache::RangePin _arrivedBlockPin;
    FileSystem::FileCache::RangePin _requestBlockPin;
};
} // namespace FastTransport::FileCache
