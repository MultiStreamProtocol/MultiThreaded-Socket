#include "ResponseReadlinkInJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>
#include <utility>

#include "ClientLeaf.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadlinkInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseReadlinkInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadlinkInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t inode = 0;
    int error = 0;
    reader >> request;
    reader >> inode;
    reader >> error;
    const auto sent = fileTree.GetClientSession().TakeSentRequest(request);

    TRACER() << "Execute"
             << " request: " << request
             << " error: " << error;

    if (error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }
    std::string target;
    reader >> target;
    // The kernel holds the inode until the reply.
    auto* const leaf = ToClientLeaf(inode);
    FUSE_ASSERT_REPLY(fuse_reply_readlink(FUSE_UNTRACK(request), target.c_str()));
    if (leaf != nullptr && !leaf->Client().ChangedSince(sent.changes)) {
        leaf->Client().SetLinkTarget(std::move(target));
    }
    return {};
}

} // namespace FastTransport::TaskQueue
