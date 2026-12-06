#include "ResponseWriteInJob.hpp"
#include <Tracy.hpp>

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/types.h>

#include "FileCache/ResizeLeafCacheJob.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() LOGGER() << "[ResponseWriteInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseWriteInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseWriteInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t inode = 0;
    int error = 0;
    reader >> request;
    reader >> inode;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << request
             << " error: " << error;

    if (error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return GetFreeReadPackets();
    }

    std::size_t written = 0;
    off_t size = 0;
    off_t offset = 0;
    reader >> written;
    reader >> size;
    reader >> offset;

    // The kernel holds a reference to the inode for the whole request.
    Leaf& leaf = GetLeaf(inode, fileTree);
    scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), inode, static_cast<std::uintmax_t>(size), ResizeLeafCacheJob::Written { .offset = offset, .length = written }, request,
        [written](fuse_req_t req) { return fuse_reply_write(req, written); }));

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
