#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <sys/types.h>

#include "CacheTreeJob.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::TaskQueue {

// The server failed a block fetch (a read sent without a FUSE request: block
// fetch or prefetch). Clears the block's InFlight state so it can be fetched
// again and settles the FUSE reads waiting on it, which would otherwise hang:
// on EBADF (the handle used for the fetch was released meanwhile) those that
// read with another handle retry with it, and those that read with the failed
// handle (a retry would fail the same way, forever) and any read on any other
// error are answered with the error.
class FailBlockCacheJob : public CacheTreeJob {
public:
    FailBlockCacheJob(fuse_ino_t inode, off_t offset, int error, FileSystem::RemoteFileId remoteFile);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;

    [[nodiscard]] fuse_ino_t GetInode() const noexcept override { return _inode; }

private:
    fuse_ino_t _inode;
    off_t _offset;
    int _error;
    FileSystem::RemoteFileId _remoteFile; // handle the failed fetch used
};

} // namespace FastTransport::TaskQueue
