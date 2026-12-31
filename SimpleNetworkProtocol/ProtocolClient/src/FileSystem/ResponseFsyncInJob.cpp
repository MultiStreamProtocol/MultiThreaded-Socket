#include "ResponseFsyncInJob.hpp"
#include <Tracy.hpp>
#include <cerrno>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "ResponseInFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseFsyncInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseFsyncInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseFsyncInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t syncId = 0;
    int error = 0;
    reader >> syncId;
    reader >> error;
    if (reader.IsBad()) {
        error = EIO;
    }

    TRACER() << "Execute"
             << " sync: " << syncId
             << " error: " << error;

    const auto sync = dynamic_cast<IClientTaskScheduler&>(scheduler).GetPendingSyncs().Take(syncId);
    if (sync.request == nullptr) {
        // Too late: the fsync has failed, the handle may be closed.
        return {};
    }

    if (sync.handle == nullptr) {
        // The server answers what it was not asked.
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(sync.request), EIO));
        return {};
    }

    // The kernel holds the inode and the handle for the whole request. The
    // answers to the writes before the fsync came before this one.
    Leaf& leaf = GetLeaf(sync.inode, fileTree);
    if (error == 0) {
        leaf.Client().NoteSynced(syncId);
    }
    const int writeError = leaf.Client().TakeWriteError(sync.handle->failedWritesSeen);
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(sync.request), writeError != 0 ? writeError : error));
    return {};
}

} // namespace FastTransport::TaskQueue
