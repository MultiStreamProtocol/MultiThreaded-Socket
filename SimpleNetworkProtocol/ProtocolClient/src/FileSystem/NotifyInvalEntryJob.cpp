#include "NotifyInvalEntryJob.hpp"

#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>

#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "RemoteFileSystem.hpp"
#include "WatchEventType.hpp"

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message NotifyInvalEntryJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    std::uint32_t eventTypeRaw = 0;
    std::uint64_t parentServerInode = 0;
    std::string name;
    std::uint64_t serverInode = 0;
    std::uint64_t size = 0;
    std::uint8_t isDirRaw = 0;
    reader >> eventTypeRaw;
    reader >> parentServerInode;
    reader >> name;
    reader >> serverInode;
    reader >> size;
    reader >> isDirRaw;

    const auto eventType = static_cast<FileSystem::WatchEventType>(eventTypeRaw);
    const bool isDir = isDirRaw != 0;

    // The server sends the root as RootInode (see ProcessInotifyEventJob).
    const auto parentLeaf = parentServerInode == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(parentServerInode);
    // The client changed this name itself since: what it did comes last.
    if (parentLeaf != nullptr && !fileTree.IsNameChanging(*parentLeaf, name)) {
        // Its times; and a listing that is being read may lack the name.
        parentLeaf->InvalidateAttributes();
        if (eventType == FileSystem::WatchEventType::Created || eventType == FileSystem::WatchEventType::MovedTo) {
            const auto fileType = isDir ? std::filesystem::file_type::directory : std::filesystem::file_type::regular;
            parentLeaf->AddOrReplaceChild(std::filesystem::path(name), fileType, static_cast<std::uintmax_t>(size), serverInode);
            // Invalidate any negative dentry cached by the kernel for this name,
            // otherwise lookup will keep returning ENOENT until the TTL expires.
            // Queued, not called inline: see FuseNotifier.hpp for the deadlock.
            if (auto* const notifier = RemoteFileSystem::notifier.load(); notifier != nullptr) {
                notifier->InvalidateEntry(GetINode(*parentLeaf), name);
            }
        } else if (eventType == FileSystem::WatchEventType::Deleted || eventType == FileSystem::WatchEventType::MovedFrom) {
            parentLeaf->RemoveChild(name);
            parentLeaf->NoteMissing(name);
            if (auto* const notifier = RemoteFileSystem::notifier.load(); notifier != nullptr) {
                notifier->InvalidateEntry(GetINode(*parentLeaf), name);
            }
        }
    }

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
