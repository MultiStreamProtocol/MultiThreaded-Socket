#include "ResponseRenameInJob.hpp"
#include "LocalChanges.hpp"
#include <Tracy.hpp>
#include <cerrno>

#include <cstdint>
#include <cstdio>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <string>
#include <utility>

#include "FileSystem/FileCache/InvalidateCacheLeafJob.hpp"
#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseRenameInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseRenameInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseRenameInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::string name;
    std::string newName;
    std::uint32_t flags = 0;
    int error = 0;
    reader >> requestId;
    reader >> name;
    reader >> newName;
    reader >> flags;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name
             << " newName: " << newName
             << " error: " << error;

    if (requestId == NoWaitingRequest) {
        // Done on the client already (RequestRenameJob).
        LocalChanges::End(fileTree, GetChange());
        if (error != 0 && !GetChange().Empty()) {
            LocalChanges::Refuse(fileTree, GetChange(), error);
        }
        return GetFreeReadPackets();
    }
    auto* const request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }

    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);
    if (error == 0 && (sent.inode == 0 || sent.newParent == 0)) {
        // The server answers what it was not asked.
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EIO));
        return GetFreeReadPackets();
    }

    if (error == 0) {
        // The kernel holds both parents for the whole request, so their
        // Leaves are alive. A replaced target stays alive until the kernel
        // forgets it (see Leaf).
        Leaf& parent = GetLeaf(sent.inode, fileTree);
        Leaf& newParent = GetLeaf(sent.newParent, fileTree);
        // Their cached data goes with them (BlockCache::GetCachePath).
        if ((flags & RENAME_EXCHANGE) != 0) {
            parent.ExchangeChildren(name, newParent, newName);
        } else {
            parent.MoveChild(name, newParent, newName);
        }
    }
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
