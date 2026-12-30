#include "NotifyInvalInodeJob.hpp"

#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FileSystem/FileCache/InvalidateCacheLeafJob.hpp"
#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "RemoteFileSystem.hpp"

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message NotifyInvalInodeJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    std::uint64_t serverInode = 0;
    reader >> serverInode;
    bool hasStatus = false;
    reader >> hasStatus;
    Status status;
    if (hasStatus) {
        ReadStatus(status);
        hasStatus = !reader.IsBad();
    }

    // The server sends the root as RootInode (see ProcessInotifyEventJob).
    auto leaf = serverInode == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(serverInode);
    if (leaf != nullptr) {
        if (leaf->Client().HasWritesInFlight()) {
            // The server applies them to the changed file: in the ranges the client wrote its data
            // stays, the rest is the other's. The dropped cache is read again after that.
            LOGGER() << "[NotifyInvalInodeJob] " << "changed by someone else while the client's writes are on their way: " << leaf->GetFullPath();
        }
        leaf->Client().InvalidateAttributes();
        leaf->Client().NoteForeignChange();
        const auto clientInode = GetINode(*leaf);
        const bool current = hasStatus && IsStatusCurrent(fileTree, *leaf, status);
        if (current) {
            KeepStatus(*leaf, status);
        }
        if (current && leaf->GetType() == std::filesystem::file_type::regular) {
            // Also if the mtime is the same: two changes may be faster than the server's clock.
            leaf->Client().SetServerMtime(status.attr.st_mtim);
            UpdateData(scheduler, *leaf, clientInode, static_cast<std::uintmax_t>(status.attr.st_size), DataChange::Foreign, nullptr, [](fuse_req_t) { return 0; });
            return GetFreeReadPackets();
        }
        // The job holds the leaf shared_ptr itself — that keeps the Leaf
        // alive across the dispatch hop to the cacheTreeQueue shard without
        // needing to touch nlookup/_selfPin (which would force them into
        // multi-thread access).
        dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleCacheTreeJob(std::make_unique<InvalidateCacheLeafJob>(
            std::move(leaf), clientInode, RemoteFileSystem::notifier.load()));
    }

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
