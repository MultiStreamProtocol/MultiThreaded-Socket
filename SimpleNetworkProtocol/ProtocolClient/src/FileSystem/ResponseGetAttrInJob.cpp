#include "ResponseGetAttrInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/stat.h>

#include "FileCache/ResizeLeafCacheJob.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() LOGGER() << "[ResponseGetAttrInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseGetAttrInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseGetAttrInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    int error = 0;
    reader >> request;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << request;

    if (error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }

    struct stat stbuf {};
    reader >> stbuf.st_ino;
    reader >> stbuf.st_mode;
    reader >> stbuf.st_nlink;
    reader >> stbuf.st_size;
    reader >> stbuf.st_uid;
    reader >> stbuf.st_gid;
    reader >> stbuf.st_mtim;
    reader >> stbuf.st_atim;
    reader >> stbuf.st_ctim;

    // A regular file whose size changed (truncate, or a write by someone
    // else): the cached data is stale. Reply only after the cache is dropped,
    // so the kernel cannot read the old data after this reply.
    // st_ino is the client inode; the kernel holds a reference to it.
    if (S_ISREG(stbuf.st_mode)) { // NOLINT(hicpp-signed-bitwise)
        Leaf& leaf = GetLeaf(stbuf.st_ino, fileTree);
        if (leaf.GetSize() != static_cast<std::uintmax_t>(stbuf.st_size)) {
            scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), stbuf.st_ino, static_cast<std::uintmax_t>(stbuf.st_size), ResizeLeafCacheJob::Written {}, request,
                [stbuf](fuse_req_t req) { return fuse_reply_attr(req, &stbuf, 1.0); }));
            return reader.GetPackets();
        }
    }

    error = FUSE_ASSERT_REPLY(fuse_reply_attr(FUSE_UNTRACK(request), &stbuf, 1.0));

    TRACER() << "Reply with attributes"
             << " request: " << request
             << " error: " << error;

    return reader.GetPackets();
}

} // namespace FastTransport::TaskQueue
