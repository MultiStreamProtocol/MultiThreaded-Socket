#include "ResponseUnlinkInJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>

#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() LOGGER() << "[ResponseUnlinkInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseUnlinkInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseUnlinkInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t clientParent = 0;
    std::string name;
    int error = 0;
    reader >> request;
    reader >> clientParent;
    reader >> name;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << request
             << " name: " << name
             << " error: " << error;

    if (error == 0) {
        // The kernel holds a reference to the parent for the whole request,
        // so its Leaf is alive. The removed Leaf stays alive until the
        // kernel forgets it (see Leaf).
        GetLeaf(clientParent, fileTree).RemoveChild(name);
    }
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
