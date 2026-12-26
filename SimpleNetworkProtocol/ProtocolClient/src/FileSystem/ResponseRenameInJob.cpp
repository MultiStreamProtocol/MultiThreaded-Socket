#include "ResponseRenameInJob.hpp"
#include "LocalChanges.hpp"
#include <Tracy.hpp>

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
    fuse_ino_t clientParent = 0;
    std::string name;
    fuse_ino_t clientNewParent = 0;
    std::string newName;
    std::uint32_t flags = 0;
    int error = 0;
    reader >> requestId;
    reader >> clientParent;
    reader >> name;
    reader >> clientNewParent;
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

    if (error == 0) {
        // The kernel holds both parents for the whole request, so their
        // Leaves are alive. A replaced target stays alive until the kernel
        // forgets it (see Leaf).
        Leaf& parent = GetLeaf(clientParent, fileTree);
        Leaf& newParent = GetLeaf(clientNewParent, fileTree);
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
