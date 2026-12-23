#include "ResponseRenameInJob.hpp"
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

#define TRACER() TRACE_LOGGER() << "[ResponseRenameInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseRenameInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseRenameInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t clientParent = 0;
    std::string name;
    fuse_ino_t clientNewParent = 0;
    std::string newName;
    std::uint32_t flags = 0;
    int error = 0;
    reader >> request;
    reader >> clientParent;
    reader >> name;
    reader >> clientNewParent;
    reader >> newName;
    reader >> flags;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << request
             << " name: " << name
             << " newName: " << newName
             << " error: " << error;

    if (error == 0) {
        // The kernel holds both parents for the whole request, so their
        // Leaves are alive. A replaced target stays alive until the kernel
        // forgets it (see Leaf).
        Leaf& parent = GetLeaf(clientParent, fileTree);
        Leaf& newParent = GetLeaf(clientNewParent, fileTree);
        std::shared_ptr<Leaf> moved;
        std::shared_ptr<Leaf> exchanged;
        if ((flags & RENAME_EXCHANGE) != 0) {
            std::tie(moved, exchanged) = parent.ExchangeChildren(name, newParent, newName);
        } else {
            moved = parent.MoveChild(name, newParent, newName);
        }
        // The data cache on disk is keyed by the file name: drop what the
        // moved files had cached instead of reading it under the new name.
        for (const auto& leaf : { std::move(moved), std::move(exchanged) }) {
            if (leaf != nullptr) {
                const auto clientInode = GetINode(*leaf);
                dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleCacheTreeJob(std::make_unique<InvalidateCacheLeafJob>(leaf, clientInode, nullptr));
            }
        }
    }
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
