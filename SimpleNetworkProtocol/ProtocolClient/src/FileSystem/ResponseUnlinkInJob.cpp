#include "ResponseUnlinkInJob.hpp"
#include "LocalChanges.hpp"
#include <Tracy.hpp>

#include <cerrno>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>

#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "RemoteFileSystem.hpp"
#include "UnsyncedChanges.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseUnlinkInJob] " // NOLINT(cppcoreguidelines-macro-usage)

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

    if (request == nullptr) {
        // Removed on the client already (RequestUnlinkJob). If the server failed,
        // the name may still be there: forget what the client assumed.
        LocalChanges::End(fileTree, GetChange());
        if (error != 0 && error != ENOENT && !GetChange().Empty()) {
            LocalChanges::Refuse(fileTree, GetChange(), error);
        }
        return GetFreeReadPackets();
    }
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
