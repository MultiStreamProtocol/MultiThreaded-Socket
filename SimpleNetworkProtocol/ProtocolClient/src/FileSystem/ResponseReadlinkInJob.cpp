#include "ResponseReadlinkInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>
#include <utility>

#include "ClientLeaf.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadlinkInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseReadlinkInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadlinkInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    fuse_ino_t inode = 0;
    int error = 0;
    reader >> requestId;
    reader >> inode;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << requestId
             << " error: " << error;

    auto* const request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }
    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);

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
