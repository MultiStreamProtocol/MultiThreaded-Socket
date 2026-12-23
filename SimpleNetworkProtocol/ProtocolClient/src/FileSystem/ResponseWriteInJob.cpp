#include "ResponseWriteInJob.hpp"
#include <Tracy.hpp>

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/types.h>

#include "FileCache/ResizeLeafCacheJob.hpp"
#include "FileSystem.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseWriteInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseWriteInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseWriteInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t inode = 0;
    off_t offset = 0;
    std::size_t length = 0;
    int error = 0;
    reader >> request;
    reader >> inode;
    reader >> offset;
    reader >> length;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << request
             << " error: " << error;

    std::size_t written = 0;
    off_t size = 0;
    timespec mtime {};
    if (error == 0) {
        reader >> written;
        reader >> size;
        reader >> mtime;
    }

    // The kernel holds a reference to the inode for the whole request. The
    // reply goes out after the cache shard ended the write (FinishWrite): on
    // failure the bytes ApplyWriteToCacheJob put into the cache are dropped.
    Leaf& leaf = GetLeaf(inode, fileTree);
    leaf.NoteWriteAnswered(error == 0 ? &mtime : nullptr);
    // The write changed the file's times on the server. With the writeback
    // cache the kernel keeps them itself; without it the next getattr must
    // ask the server.
    if (!FastTransport::FileSystem::FileSystem::writebackCache) {
        leaf.InvalidateAttributes();
    }
    const ResizeLeafCacheJob::Written finished { .offset = offset, .length = length, .failed = error != 0 };
    if (error != 0) {
        scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), inode, leaf.GetSize(), finished, request,
            [error](fuse_req_t req) { return fuse_reply_err(req, error); }));
    } else {
        scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), inode, static_cast<std::uintmax_t>(size), finished, request,
            [written](fuse_req_t req) { return fuse_reply_write(req, written); }));
    }

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
