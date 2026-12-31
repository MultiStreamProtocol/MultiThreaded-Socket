#include "ResponseSetXattrInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "ClientLeaf.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseSetXattrInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseSetXattrInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseSetXattrInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    int error = 0;
    reader >> requestId;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << requestId
             << " error: " << error;

    auto* const request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }

    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);
    // Again: the answer to an earlier request may have brought the old ctime.
    // The kernel holds the inode for the whole request.
    InvalidateAttributes(&fileTree, sent.inode);
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
    return {};
}

} // namespace FastTransport::TaskQueue
