#include "ResponseSetXattrInJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "ClientLeaf.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseSetXattrInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseSetXattrInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseSetXattrInJob::ExecuteResponse");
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

    // Again: the answer to an earlier request may have brought the old ctime.
    // The kernel holds the inode for the whole request.
    InvalidateAttributes(&fileTree, inode);
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
    return {};
}

} // namespace FastTransport::TaskQueue
