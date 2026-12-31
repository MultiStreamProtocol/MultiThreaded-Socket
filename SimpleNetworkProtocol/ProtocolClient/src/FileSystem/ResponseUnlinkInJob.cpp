#include "ResponseUnlinkInJob.hpp"
#include "LocalChanges.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <filesystem>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>

#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileSystem.hpp"
#include "UnsyncedChanges.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseUnlinkInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseUnlinkInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseUnlinkInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::string name;
    int error = 0;
    reader >> requestId;
    reader >> name;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name
             << " error: " << error;

    if (requestId == NoWaitingRequest) {
        // Removed on the client already (RequestUnlinkJob). If the server failed,
        // the name may still be there: forget what the client assumed.
        LocalChanges::End(fileTree, GetChange());
        if (error != 0 && error != ENOENT && !GetChange().Empty()) {
            LocalChanges::Refuse(fileTree, GetChange(), error);
        }
        return GetFreeReadPackets();
    }
    auto* const request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }
    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);
    if (error == 0 && sent.inode == 0) {
        // The server answers what it was not asked.
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EIO));
        return GetFreeReadPackets();
    }
    if (error == 0) {
        // The kernel holds a reference to the parent for the whole request,
        // so its Leaf is alive. The removed Leaf stays alive until the
        // kernel forgets it (see Leaf).
        Leaf& parent = GetLeaf(sent.inode, fileTree);
        const auto removed = parent.FindChild(name);
        parent.RemoveChild(name);
        if (removed != nullptr) {
            removed->Client().NoteRemoved(removed->GetType() == std::filesystem::file_type::directory);
        }
    }
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
