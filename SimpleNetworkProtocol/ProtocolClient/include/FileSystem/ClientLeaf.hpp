#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/stat.h>

#include "FileSystem.hpp"
#include "Leaf.hpp"

namespace FastTransport::TaskQueue {

// The client Leaf a FUSE inode names (its address), or nullptr for the root,
// whose attributes the client always asks the server for. Main queue only.
inline FileSystem::Leaf* ToClientLeaf(fuse_ino_t inode)
{
    if (inode == FUSE_ROOT_ID) {
        return nullptr;
    }
    return reinterpret_cast<FileSystem::Leaf*>(inode); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}

// The client is about to change the file on the server: the attributes it
// keeps go stale, so the next getattr asks the server.
inline void InvalidateAttributes(fuse_ino_t inode)
{
    if (auto* leaf = ToClientLeaf(inode); leaf != nullptr) {
        leaf->InvalidateAttributes();
    }
}

// The same for the entry `name` of the directory `parent`, if the client
// knows it.
inline void InvalidateChildAttributes(fuse_ino_t parent, const std::string& name)
{
    if (auto* leaf = ToClientLeaf(parent); leaf != nullptr) {
        if (auto child = leaf->FindChild(name); child != nullptr) {
            child->InvalidateAttributes();
        }
    }
}

// The client is about to remove the name `name` from the directory `parent`.
// The file loses a link and its ctime changes; with the writeback cache the
// kernel keeps the ctime of a regular file itself, so the client only counts
// the link down and keeps answering for the file, which may still be open.
inline void NoteChildUnlinked(fuse_ino_t parent, const std::string& name)
{
    auto* leaf = ToClientLeaf(parent);
    auto child = leaf != nullptr ? leaf->FindChild(name) : nullptr;
    if (child == nullptr) {
        return;
    }
    const auto& attributes = child->GetAttributes();
    if (FastTransport::FileSystem::FileSystem::writebackCache && attributes && S_ISREG(attributes->mode) && attributes->nlink > 0) { // NOLINT(hicpp-signed-bitwise)
        child->DropLink();
    } else {
        child->InvalidateAttributes();
    }
}

} // namespace FastTransport::TaskQueue
