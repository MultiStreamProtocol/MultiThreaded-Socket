#include "ResponseUnlinkInJob.hpp"
#include <Tracy.hpp>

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
        fileTree.GetUnsyncedChanges().OtherAnswered();
        // Unlinked on the client already (RequestUnlinkJob); clientParent is
        // the parent's server inode. If the server failed, the name may still
        // be there: forget what the client assumed.
        if (error != 0) {
            LOGGER() << "[ResponseUnlinkInJob] " << "unlink failed on the server after the client did it"
                     << " name: " << name
                     << " error: " << error;
            if (const auto parent = fileTree.FindLeafByServerInode(clientParent); parent != nullptr) {
                parent->SetChildrenKnown(false);
                if (auto* const notifier = RemoteFileSystem::notifier.load(); notifier != nullptr) {
                    notifier->InvalidateEntry(GetINode(*parent), name);
                }
            }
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
