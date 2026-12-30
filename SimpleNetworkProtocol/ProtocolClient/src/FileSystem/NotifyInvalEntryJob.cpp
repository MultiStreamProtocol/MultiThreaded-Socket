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

ResponseInFuseNetworkJob::Message NotifyInvalEntryJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    std::uint64_t parentServerInode = 0;
    std::string name;
    bool exists = false;
    Status status;
    reader >> parentServerInode;
    reader >> name;
    reader >> exists;
    if (exists) {
        ReadStatus(status);
    }
    if (reader.IsBad()) {
        return GetFreeReadPackets();
    }

    // The server sends the root as RootInode (see ProcessInotifyEventJob).
    const auto parentLeaf = parentServerInode == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(parentServerInode);
    // The client changed this name itself since: what it did comes last.
    if (parentLeaf == nullptr || fileTree.GetClientSession().IsNameChanging(*parentLeaf, name)) {
        if (exists) {
            // The server counted a lookup.
            fileTree.QueueServerForget(status.attr.st_ino, 1);
        }
        return GetFreeReadPackets();
    }
    // Its times; and a listing that is being read may lack the name.
    parentLeaf->Client().InvalidateAttributes();
    auto* const notifier = RemoteFileSystem::notifier.load();
    if (exists) {
        const auto size = static_cast<std::uintmax_t>(status.attr.st_size);
        auto& leaf = parentLeaf->AddOrReplaceChild(std::filesystem::path(name), ToFileType(ToFileKind(status.attr.st_mode)), size, status.attr.st_ino);
        leaf.NoteServerLookup();
        // It may be another file moved over the one the client knows.
        leaf.Client().InvalidateAttributes();
        // The server does not tell of what happens in a directory nobody used yet.
        if (leaf.GetType() != std::filesystem::file_type::directory && IsStatusCurrent(fileTree, leaf, status)) {
            const DataChange change = CheckData(leaf, status.attr);
            KeepStatus(leaf, status);
            if (change != DataChange::None) {
                UpdateData(scheduler, leaf, GetINode(leaf), size, change, nullptr, [](fuse_req_t) { return 0; });
            }
        }
        // Invalidate any negative dentry cached by the kernel for this name,
        // otherwise lookup will keep returning ENOENT until the TTL expires.
        // Queued, not called inline: see FuseNotifier.hpp for the deadlock.
        if (notifier != nullptr) {
            notifier->InvalidateEntry(GetINode(*parentLeaf), name);
            NoteLinksChanged(*notifier, leaf);
        }
        return GetFreeReadPackets();
    }
    const auto leaf = parentLeaf->FindChild(name);
    parentLeaf->RemoveChild(name);
    parentLeaf->Directory().NoteMissing(name);
    if (notifier != nullptr) {
        notifier->InvalidateEntry(GetINode(*parentLeaf), name);
        if (leaf != nullptr && !leaf->IsDetached()) {
            NoteLinksChanged(*notifier, *leaf);
        }
    }
    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
