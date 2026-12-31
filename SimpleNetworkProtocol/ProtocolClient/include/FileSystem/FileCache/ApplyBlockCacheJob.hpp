#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <sys/types.h>

#include "BlockFetches.hpp"
#include "CacheTreeJob.hpp"
#include "IPacket.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {

// Applies an incoming network read block to the file cache and replies to
// any waiting FUSE requests.  Runs on the cacheTreeQueue so that mainQueue
// is free to process further incoming network responses immediately.
class ApplyBlockCacheJob : public CacheTreeJob {
    using Message = Protocol::IPacket::List;

public:
    ApplyBlockCacheJob(FileSystem::WaitingRequest request, fuse_ino_t inode, size_t size,
        off_t offset, off_t skipped, Message&& data);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;

    [[nodiscard]] fuse_ino_t GetInode() const noexcept override { return _inode; }

private:
    void Apply(FileSystem::Leaf& leaf, ITaskScheduler& scheduler, FileTree& tree);
    // The client wrote parts of the block that are not in memory.
    void MergePart(FileSystem::Leaf& leaf, std::size_t blockIndex, std::size_t size, const FileSystem::BlockFetches::Reads& reads);

    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    size_t _size;
    off_t _offset;
    off_t _skipped;
    Message _data;
};

} // namespace FastTransport::TaskQueue
