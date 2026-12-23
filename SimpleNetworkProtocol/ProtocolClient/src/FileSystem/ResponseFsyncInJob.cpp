#include "ResponseFsyncInJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "ResponseInFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseFsyncInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseFsyncInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseFsyncInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t inode = 0;
    FileHandle* handle = nullptr; // NOLINT(misc-const-correctness)
    int error = 0;
    reader >> request;
    reader >> inode;
    reader >> handle;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << request
             << " error: " << error;

    // The kernel holds the inode and the handle for the whole request. The
    // answers to the writes before the fsync came before this one.
    const int writeError = GetLeaf(inode, fileTree).TakeWriteError(handle->failedWritesSeen);
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), writeError != 0 ? writeError : error));
    return {};
}

} // namespace FastTransport::TaskQueue
