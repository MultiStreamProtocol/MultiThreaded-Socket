#pragma once

#include <cstddef>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <sys/types.h>

#include "IPendingJob.hpp"
#include "RemoteFileHandle.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::FileSystem {
class FileTree;
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {
class ITaskScheduler;
} // namespace FastTransport::TaskQueue

namespace FastTransport::FileCache {

// A read that waits for a block (BlockCache::AddPendingJob). When the block
// arrives, FuseReadFileJob looks at the whole read again.
class FuseReadFilePendingJob final : public FileSystem::IPendingJob {
public:
    FuseReadFilePendingJob(FileSystem::WaitingRequest request, fuse_ino_t inode, size_t size, off_t offset,
        FileSystem::RemoteFileId remoteFile, size_t arrivedBlockIndex, FileSystem::Leaf& leaf, TaskQueue::ITaskScheduler& scheduler);

    void Execute() override;
    void ExecuteNow(FileSystem::FileTree& tree) override;
    void Cancel() override;
    void Fail(int error) override;
    void Eof(off_t eofOffset) override;
    [[nodiscard]] FileSystem::RemoteFileId GetRemoteFile() const override { return _remoteFile; }

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    size_t _size;
    off_t _offset;
    FileSystem::RemoteFileId _remoteFile;
    size_t _arrivedBlockIndex;
    std::reference_wrapper<FileSystem::Leaf> _leaf;
    std::reference_wrapper<TaskQueue::ITaskScheduler> _scheduler;
};

} // namespace FastTransport::FileCache
