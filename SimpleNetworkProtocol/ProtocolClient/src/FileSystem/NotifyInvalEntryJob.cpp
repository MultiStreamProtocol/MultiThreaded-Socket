#include "NotifyInvalEntryJob.hpp"

#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>

#include "FileKind.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "RemoteFileSystem.hpp"
#include "WatchEventType.hpp"

namespace FastTransport::TaskQueue {

namespace {
    // The kernel keeps the number of links with the other names.
    void NoteLinksChanged(FileSystem::FuseNotifier& notifier, const FileSystem::Leaf& leaf)
    {
        if (leaf.GetNlookup() > 0) {
            notifier.InvalidateAttributes(reinterpret_cast<fuse_ino_t>(&leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        }
    }
} // namespace

ResponseInFuseNetworkJob::Message NotifyInvalEntryJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    std::uint32_t eventTypeRaw = 0;
    std::uint64_t parentServerInode = 0;
    std::string name;
    std::uint64_t serverInode = 0;
    std::uint64_t size = 0;
    auto kind = FileKind::Regular;
    reader >> eventTypeRaw;
    reader >> parentServerInode;
    reader >> name;
    reader >> serverInode;
    reader >> size;
    reader >> kind;

    const auto eventType = static_cast<FileSystem::WatchEventType>(eventTypeRaw);

    // The server sends the root as RootInode (see ProcessInotifyEventJob).
    const auto parentLeaf = parentServerInode == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(parentServerInode);
    // The client changed this name itself since: what it did comes last.
    if (parentLeaf != nullptr && !fileTree.GetClientSession().IsNameChanging(*parentLeaf, name)) {
        // Its times; and a listing that is being read may lack the name.
        parentLeaf->Client().InvalidateAttributes();
        if (eventType == FileSystem::WatchEventType::Created || eventType == FileSystem::WatchEventType::MovedTo) {
            auto& leaf = parentLeaf->AddOrReplaceChild(std::filesystem::path(name), ToFileType(kind), static_cast<std::uintmax_t>(size), serverInode);
            // It may be another file moved over the one the client knows.
            leaf.Client().InvalidateAttributes();
            // Invalidate any negative dentry cached by the kernel for this name,
            // otherwise lookup will keep returning ENOENT until the TTL expires.
            // Queued, not called inline: see FuseNotifier.hpp for the deadlock.
            if (auto* const notifier = RemoteFileSystem::notifier.load(); notifier != nullptr) {
                notifier->InvalidateEntry(GetINode(*parentLeaf), name);
                NoteLinksChanged(*notifier, leaf);
            }
        } else if (eventType == FileSystem::WatchEventType::Deleted || eventType == FileSystem::WatchEventType::MovedFrom) {
            const auto leaf = parentLeaf->FindChild(name);
            parentLeaf->RemoveChild(name);
            parentLeaf->NoteMissing(name);
            if (auto* const notifier = RemoteFileSystem::notifier.load(); notifier != nullptr) {
                notifier->InvalidateEntry(GetINode(*parentLeaf), name);
                if (leaf != nullptr && !leaf->IsDetached()) {
                    NoteLinksChanged(*notifier, *leaf);
                }
            }
        }
    }

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
