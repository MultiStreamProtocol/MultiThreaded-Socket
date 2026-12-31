#pragma once

#include <cstddef>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>

#include "CacheTreeJob.hpp"
#include "IPacket.hpp"
#include "ITaskScheduler.hpp"
#include "RequestCopyRangeJob.hpp"
#include "SendPool.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {

// A copy_file_range(2) of the client's kernel that is not decided yet: the client writes
// the bytes itself, or the server copies. Replies EIO if neither happens.
class RangeCopy {
public:
    using Place = RequestCopyRangeJob::Place;

    // `packets` of `pool` are for the message of the write.
    RangeCopy(FileSystem::WaitingRequest request, const Place& from, const Place& destination, std::size_t length, std::shared_ptr<Protocol::SendPool> pool, Protocol::IPacket::List&& packets);
    RangeCopy(const RangeCopy&) = delete;
    RangeCopy(RangeCopy&&) = delete;
    RangeCopy& operator=(const RangeCopy&) = delete;
    RangeCopy& operator=(RangeCopy&&) = delete;
    ~RangeCopy();

    [[nodiscard]] const Place& From() const noexcept { return _from; }
    [[nodiscard]] std::size_t GetLength() const noexcept { return _length; }

    // One of the two, once.
    void AskServer(ITaskScheduler& scheduler);
    // Writes what `source` has, `size` bytes, as an application would. Asks the
    // server if they cannot be read.
    void Write(ITaskScheduler& scheduler, fuse_bufvec& source, std::size_t size);

private:
    FileSystem::WaitingRequest _request;
    Place _from;
    Place _to;
    std::size_t _length;
    std::shared_ptr<Protocol::SendPool> _pool;
    Protocol::IPacket::List _packets;
};

// Copies between files of the mount without waiting for the server if the client has
// all the bytes: they are written to the other file like those of any write, so they
// are confirmed, kept, sent, repeated and refused like them. Runs on the shard of the
// file they come from.
class CopyCachedRangeJob : public CacheTreeJob {
public:
    // They are sent to the server, though it has them, so more is not worth it.
    static constexpr std::size_t MaxLength = 128UL * 1024;

    explicit CopyCachedRangeJob(std::unique_ptr<RangeCopy> copy);
    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _inode; }

private:
    std::unique_ptr<RangeCopy> _copy;
    fuse_ino_t _inode;
};

} // namespace FastTransport::TaskQueue
