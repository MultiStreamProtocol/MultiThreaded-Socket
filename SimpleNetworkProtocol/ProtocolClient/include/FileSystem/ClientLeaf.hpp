#pragma once

#include <chrono>
#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/stat.h>

#include "FileSystem.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"

namespace FastTransport::TaskQueue {

// The client Leaf a FUSE inode names (its address), or nullptr for the root: only
// the tree knows that (LocalChanges::ToLeaf). Main queue only.
inline FileSystem::Leaf* ToClientLeaf(fuse_ino_t inode)
{
    if (inode == FUSE_ROOT_ID) {
        return nullptr;
    }
    return reinterpret_cast<FileSystem::Leaf*>(inode); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}

// The other way round, for a file: the root has no address of its own there.
inline fuse_ino_t FileInodeOf(const FileSystem::Leaf& file) noexcept
{
    return reinterpret_cast<fuse_ino_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

// The kernel asked for the entry: it stays for another lifetime.
inline void NoteUsed(fuse_ino_t inode)
{
    if (auto* leaf = ToClientLeaf(inode); leaf != nullptr && leaf->GetTree() != nullptr) {
        leaf->GetTree()->NoteUsed(*leaf, std::chrono::steady_clock::now());
    }
}

// The client is about to change the file on the server: the attributes it
// keeps go stale, so the next getattr asks the server. `tree` may be null in tests.
inline void InvalidateAttributes(FileSystem::FileTree* tree, fuse_ino_t inode)
{
    if (auto* leaf = LocalChanges::ToLeaf(tree, inode); leaf != nullptr) {
        leaf->Client().InvalidateAttributes();
    }
}

// The names in the directory change, and with them its times and links.
inline void InvalidateTimes(FileSystem::FileTree* tree, fuse_ino_t inode)
{
    if (auto* leaf = LocalChanges::ToLeaf(tree, inode); leaf != nullptr) {
        leaf->Client().InvalidateTimes();
    }
}

// InvalidateAttributes for the entry `name` of the directory `parent`, if the client
// knows it.
inline void InvalidateChildAttributes(fuse_ino_t parent, const std::string& name)
{
    if (auto* leaf = ToClientLeaf(parent); leaf != nullptr) {
        if (const auto child = leaf->FindChild(name); child != nullptr) {
            child->Client().InvalidateAttributes();
        }
    }
}

// The client is about to remove the name `name` from the directory `parent`.
// The file loses a link and its ctime changes.
inline void NoteChildUnlinked(fuse_ino_t parent, const std::string& name)
{
    auto* leaf = ToClientLeaf(parent);
    if (const auto child = leaf != nullptr ? leaf->FindChild(name) : nullptr; child != nullptr) {
        child->Client().InvalidateAttributes();
    }
}

} // namespace FastTransport::TaskQueue
