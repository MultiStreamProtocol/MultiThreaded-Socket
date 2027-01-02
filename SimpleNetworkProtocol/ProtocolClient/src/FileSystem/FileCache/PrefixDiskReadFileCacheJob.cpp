#include "PrefixDiskReadFileCacheJob.hpp"
#include <Tracy.hpp>

#include <bit>
#include <memory>

#include <fuse3/fuse_lowlevel.h>
#include <utility>

#include "FuseRequestTracker.hpp"
#include "IPacket.hpp"
#include "ITaskScheduler.hpp"
#include "NativeFile.hpp"

namespace FastTransport::FileCache {

PrefixDiskReadFileCacheJob::PrefixDiskReadFileCacheJob(FileSystem::WaitingRequest request,
    FileSystem::FileCache::PinnedFuseBufVec prefixData,
    std::shared_ptr<FileSystem::NativeFile> file, off_t diskOffset, size_t diskSize, std::shared_ptr<const void> diskPin)
    : _request(std::move(request))
    , _prefixData(std::move(prefixData))
    , _file(std::move(file))
    , _diskOffset(diskOffset)
    , _diskSize(diskSize)
    , _diskPin(std::move(diskPin))
{
}

TaskQueue::DiskJob::Data PrefixDiskReadFileCacheJob::ExecuteDisk(TaskQueue::ITaskScheduler& /*scheduler*/, Protocol::IPacket::List&& free)
{
    ZoneScopedN("PrefixDiskReadFileCacheJob::ExecuteDisk");
    const std::size_t prefixCount = _prefixData->count;
    const std::size_t totalCount = prefixCount + 1;
    auto combined = FileSystem::FileCache::AllocateFuseBufVec(totalCount);
    combined->count = totalCount;
    combined->idx = 0;
    combined->off = 0;

    // Entries 0..n-1: memory portions from block B.
    for (std::size_t i = 0; i < prefixCount; ++i) {
        combined->buf[i] = _prefixData->buf[i]; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    }

    // Entry n: disk portion for block B+1.
    combined->buf[prefixCount] = {}; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index,bugprone-invalid-enum-default-initialization)
    combined->buf[prefixCount].size = _diskSize; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    combined->buf[prefixCount].flags = std::bit_cast<fuse_buf_flags>( // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
        static_cast<unsigned int>(FUSE_BUF_IS_FD) | static_cast<unsigned int>(FUSE_BUF_FD_SEEK));
    combined->buf[prefixCount].fd = _file->GetHandle(); // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    combined->buf[prefixCount].pos = _diskOffset; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)

    // Splice like ReadFileCacheJob: the disk part goes file -> pipe -> /dev/fuse
    // without passing through user space. With NO_SPLICE libfuse would allocate a
    // bounce buffer for the whole reply, pread the disk part into it and memcpy
    // the memory parts after it.
    FUSE_REPLY_SHUTDOWN(fuse_reply_data(FUSE_UNTRACK(_request), combined.get(), FUSE_BUF_SPLICE_MOVE));
    // _prefixData destructs here: pin unpins Ranges → blocks can now be evicted to disk.
    return std::move(free);
}

} // namespace FastTransport::FileCache
