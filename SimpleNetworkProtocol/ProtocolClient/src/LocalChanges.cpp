#include "LocalChanges.hpp"

#include <climits>
#include <cstdint>
#include <ctime>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <optional>
#include <string>
#include <sys/stat.h>

#include "FileKind.hpp"
#include "FileTree.hpp"
#include "FuseNotifier.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "LocalChange.hpp"
#include "Logger.hpp"
#include "RemoteFileSystem.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::TaskQueue {

using FileSystem::FileTree;
using FileSystem::Leaf;

namespace {
    fuse_ino_t FuseInode(const Leaf& leaf)
    {
        return leaf.GetParent() == nullptr ? FUSE_ROOT_ID : reinterpret_cast<fuse_ino_t>(&leaf); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }

    // The kernel asks for the name again.
    void ForgetName(Leaf& directory, const std::string& name)
    {
        directory.Directory().SetChildrenKnown(false);
        directory.Client().InvalidateAttributes();
        if (auto* const notifier = RemoteFileSystem::notifier.load(); notifier != nullptr) {
            notifier->InvalidateEntry(FuseInode(directory), name);
        }
    }
} // namespace

Leaf* LocalChanges::ToLeaf(FileTree* tree, fuse_ino_t inode)
{
    if (inode == FUSE_ROOT_ID) {
        return tree != nullptr ? &tree->GetRoot() : nullptr;
    }
    return reinterpret_cast<Leaf*>(inode); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}

std::uint64_t LocalChanges::WireInode(const Leaf& leaf)
{
    return leaf.GetParent() == nullptr ? FileSystem::RootInode : leaf.GetServerInode();
}

timespec LocalChanges::Now()
{
    timespec now {};
    // The clock file systems take their times from. A finer one is ahead of it, and
    // the server's ctime would be before the mtime the client gave the file.
    clock_gettime(CLOCK_REALTIME_COARSE, &now);
    return now;
}

bool LocalChanges::CanChange(const FileTree* tree, const Leaf* directory)
{
    if (tree == nullptr || directory == nullptr || !tree->GetClientSession().GetServerIdentity() || !tree->GetClientSession().GetUnsyncedChanges().CanAddOther()) {
        return false;
    }
    return directory->GetParent() == nullptr || (!directory->IsDetached() && directory->HasServerInode() && directory->HasServerLookups());
}

bool LocalChanges::CanSetAttributes(const FileTree* tree, const Leaf& leaf, const struct stat& known)
{
    if (!CanChange(tree, &leaf) || leaf.GetParent() == nullptr) {
        return false;
    }
    const auto& server = tree->GetClientSession().GetServerIdentity();
    return server && (server->uid == 0 || server->uid == known.st_uid);
}

std::optional<fuse_entry_param> LocalChanges::Create(FileTree* tree, fuse_ino_t parentInode, const NewEntry& entry, const timespec& now, LocalChange& change)
{
    Leaf* const parent = ToLeaf(tree, parentInode);
    if (!CanChange(tree, parent) || entry.name.size() > NAME_MAX || !parent->Directory().IsKnownMissing(entry.name)) {
        return std::nullopt;
    }
    const bool directory = S_ISDIR(entry.mode); // NOLINT(bugprone-signed-bitwise)
    const bool link = S_ISLNK(entry.mode); // NOLINT(bugprone-signed-bitwise)
    if (!directory && !link && !S_ISREG(entry.mode)) { // NOLINT(bugprone-signed-bitwise)
        return std::nullopt;
    }
    // In a set-group-ID directory the new file gets another group and mode.
    const auto& identity = tree->GetClientSession().GetServerIdentity();
    if (!identity) {
        return std::nullopt;
    }
    const auto& server = *identity;
    const bool isRoot = parent->GetParent() == nullptr;
    const auto& attributes = parent->Client().GetAttributes();
    if (!isRoot && !attributes) {
        return std::nullopt;
    }
    if (((isRoot ? server.rootMode : attributes->mode) & S_ISGID) != 0) { // NOLINT(bugprone-signed-bitwise)
        return std::nullopt;
    }

    Leaf& leaf = parent->AddOrReplaceChild(std::filesystem::path(entry.name), ToFileType(ToFileKind(entry.mode)), 0, tree->GetClientSession().NewClientInode());
    // The server takes one when it creates the file.
    leaf.AddServerLookup();

    fuse_entry_param reply {};
    reply.ino = FuseInode(leaf);
    reply.attr.st_ino = reply.ino;
    reply.attr.st_mode = entry.mode;
    reply.attr.st_nlink = directory && server.rootLinks != 1 ? 2 : 1;
    reply.attr.st_size = static_cast<off_t>(entry.linkTarget.size());
    reply.attr.st_uid = server.uid == 0 ? entry.uid : server.uid;
    reply.attr.st_gid = server.uid == 0 ? entry.gid : server.gid;
    reply.attr.st_atim = now;
    reply.attr.st_mtim = now;
    reply.attr.st_ctim = now;
    reply.attr_timeout = tree->GetKernelTimeout();
    reply.entry_timeout = reply.attr_timeout;
    leaf.Client().SetAttributesLocally(reply.attr);
    leaf.Client().SetNoXattrs(true);
    if (link) {
        leaf.Client().SetLinkTarget(entry.linkTarget);
    }
    if (directory) {
        leaf.Directory().SetChildrenKnown(true);
    }
    parent->Client().NoteOwnChange(now, true, directory ? 1 : 0);

    change.kind = LocalChange::Kind::Create;
    change.leaf = leaf.shared_from_this();
    change.parent = parent->shared_from_this();
    change.name = entry.name;
    Begin(*tree, change);
    return reply;
}

std::optional<fuse_entry_param> LocalChanges::Link(FileTree* tree, Leaf* leaf, Leaf* parent, const std::string& name, const timespec& now, LocalChange& change)
{
    if (!CanChange(tree, parent) || name.size() > NAME_MAX || !parent->Directory().IsKnownMissing(name)
        || leaf == nullptr || leaf->IsDetached() || !leaf->HasServerInode() || !leaf->HasServerLookups()) {
        return std::nullopt;
    }
    auto known = leaf->Client().GetCachedStat(FuseInode(*leaf));
    if (!known) {
        return std::nullopt;
    }
    parent->AddLink(name, leaf->shared_from_this());
    parent->Client().NoteOwnChange(now, true, 0);
    // The server takes one too.
    leaf->AddServerLookup();

    fuse_entry_param reply {};
    reply.attr = *known;
    ++reply.attr.st_nlink;
    reply.attr.st_ctim = now;
    reply.ino = reply.attr.st_ino;
    reply.attr_timeout = tree->GetKernelTimeout();
    reply.entry_timeout = reply.attr_timeout;
    leaf->Client().SetAttributesLocally(reply.attr);

    change.kind = LocalChange::Kind::Link;
    change.leaf = leaf->shared_from_this();
    change.parent = parent->shared_from_this();
    change.name = name;
    Begin(*tree, change);
    return reply;
}

std::shared_ptr<Leaf> LocalChanges::FindChangeable(Leaf& directory, const std::string& name)
{
    const auto leaf = directory.FindChild(name);
    return leaf != nullptr && leaf->HasServerInode() && leaf->HasServerLookups() ? leaf : nullptr;
}

void LocalChanges::Begin(FileTree& tree, LocalChange& change)
{
    tree.GetClientSession().GetUnsyncedChanges().AddOther();
    change.changes = tree.GetClientSession().NextChange();
    if (change.parent != nullptr) {
        tree.GetClientSession().NoteNameChanging(*change.parent, change.name);
    }
    if (change.newParent != nullptr) {
        tree.GetClientSession().NoteNameChanging(*change.newParent, change.newName);
    }
}

void LocalChanges::End(FileTree& tree, const LocalChange& change)
{
    tree.GetClientSession().GetUnsyncedChanges().OtherAnswered();
    if (change.parent != nullptr) {
        tree.GetClientSession().NoteNameChanged(*change.parent, change.name);
    }
    if (change.newParent != nullptr) {
        tree.GetClientSession().NoteNameChanged(*change.newParent, change.newName);
    }
}

void LocalChanges::Refuse(FileTree& /*tree*/, const LocalChange& change, int error)
{
    LOGGER() << "[LocalChanges] " << "the server refused a change the application was told is done"
             << " kind: " << static_cast<int>(change.kind)
             << " name: " << change.name
             << " new name: " << change.newName
             << " error: " << error;
    for (const auto& leaf : { change.leaf, change.parent, change.newParent }) {
        if (leaf != nullptr) {
            leaf->Client().NoteWriteFailed(error);
        }
    }
    switch (change.kind) {
    case LocalChange::Kind::Create:
        change.leaf->Client().NoteOpenRefused();
        if (!change.leaf->IsDetached()) {
            // Wherever it was moved since.
            for (const auto& [directory, name] : change.leaf->GetNames()) {
                directory->RemoveChild(name.native());
                ForgetName(*directory, name.native());
            }
        }
        break;
    case LocalChange::Kind::Link:
        if (change.parent->FindChild(change.name) == change.leaf) {
            change.parent->RemoveChild(change.name);
        }
        change.leaf->Client().InvalidateAttributes();
        ForgetName(*change.parent, change.name);
        break;
    case LocalChange::Kind::Rename:
        // Back, unless something else happened to the names since.
        if (change.newParent->FindChild(change.newName) == change.leaf && change.parent->FindChild(change.name) == nullptr) {
            change.newParent->MoveChild(change.newName, *change.parent, change.name);
        }
        ForgetName(*change.newParent, change.newName);
        ForgetName(*change.parent, change.name);
        break;
    case LocalChange::Kind::Remove:
        change.leaf->Client().NoteRemoved(false);
        ForgetName(*change.parent, change.name);
        break;
    case LocalChange::Kind::SetAttributes:
        change.leaf->Client().InvalidateAttributes();
        break;
    case LocalChange::Kind::None:
        break;
    }
}

} // namespace FastTransport::TaskQueue
