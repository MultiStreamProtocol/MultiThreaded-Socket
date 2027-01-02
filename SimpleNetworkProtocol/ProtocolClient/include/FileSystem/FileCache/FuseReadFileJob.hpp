#pragma once

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <sys/types.h>
#include <utility>

#include "CacheTreeJob.hpp"
#include "FileCache/Range.hpp"
#include "NativeFile.hpp"
#include "ReadPlan.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::FileCache {

class FuseReadFileJob : public TaskQueue::CacheTreeJob {
public:
    FuseReadFileJob(FileSystem::WaitingRequest request, fuse_ino_t inode, size_t size, off_t offset, FileSystem::RemoteFileId remoteFile);
    FuseReadFileJob(FileSystem::WaitingRequest request, fuse_ino_t inode, size_t size, off_t offset, FileSystem::RemoteFileId remoteFile,
        FileSystem::FileCache::RangePin arrivedBlockPin, FileSystem::FileCache::RangePin requestBlockPin);
    enum class Reader : std::uint8_t {
        // The kernel keeps nothing of what it reads.
        Direct,
        PageCache,
        // Not the application, but what reads ahead of it (KernelReadAhead).
        KernelReadAhead,
    };
    void SetReader(Reader reader) noexcept { _reader = reader; }
    // The read waited for a block: it is noted already (ReadAhead::NoteRead).
    void SetRunsAgain() noexcept { _runsAgain = true; }
    void ExecuteCachedTree(TaskQueue::ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _inode; }

private:
    void FetchBlock(FileSystem::Leaf& leaf, size_t blockIndex, FileTree& tree, TaskQueue::ITaskScheduler& scheduler);
    // Disk, DiskThenMemory or MemoryThenDisk.
    void ReadFromDisk(FileSystem::Leaf& leaf, ReadPlan& plan, FileTree& tree, TaskQueue::ITaskScheduler& scheduler);
    // What the read needs of the blocks after `blockIndex`, which is asked for: they come in
    // the same round trip.
    void RequestRest(FileSystem::Leaf& leaf, size_t blockIndex, const FileTree& tree, TaskQueue::ITaskScheduler& scheduler) const;
    // The kernel reads ahead of the application, on other threads than the one that reads.
    void ReadAheadInKernel(FileSystem::Leaf& leaf, TaskQueue::ITaskScheduler& scheduler) const;
    void TriggerPrefetch(FileSystem::Leaf& leaf, size_t blockIndex, const FileTree& tree, TaskQueue::ITaskScheduler& scheduler) const;
    static FileSystem::NativeFile::Ptr OpenCacheFile(FileSystem::Leaf& leaf, size_t blockIndex, FileTree& tree);
    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    size_t _size;
    off_t _offset;
    FileSystem::RemoteFileId _remoteFile;
    // The read continues the previous one (ReadAhead::NoteRead): read ahead.
    bool _sequential = false;
    bool _runsAgain = false;
    Reader _reader = Reader::Direct;
    // Pins to prevent eviction before ExecuteCachedTree runs.
    // _arrivedBlockPin: the block that just arrived (triggered scheduling this job).
    // _requestBlockPin: the block containing _offset (may differ from arrived block).
    FileSystem::FileCache::RangePin _arrivedBlockPin;
    FileSystem::FileCache::RangePin _requestBlockPin;
};
} // namespace FastTransport::FileCache
