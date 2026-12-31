#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <sys/types.h>

#include "CacheTreeJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {

// The server read 0 bytes at offset + skipped: that is at or past the end of
// the file on the server (it shrank since the client learned its size). Clears
// the block's InFlight state and ends the FUSE reads waiting on it at EOF: each
// returns the data before EOF, or 0 bytes. Re-running them would fetch the same
// empty block again, forever.
class EofBlockCacheJob : public CacheTreeJob {
public:
    EofBlockCacheJob(FileSystem::WaitingRequest request, fuse_ino_t inode, off_t offset, off_t skipped);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;

    [[nodiscard]] fuse_ino_t GetInode() const noexcept override { return _inode; }

private:
    FileSystem::WaitingRequest _request; // the read that asked for the data, if any
    fuse_ino_t _inode;
    off_t _offset;
    off_t _skipped;
};

} // namespace FastTransport::TaskQueue
