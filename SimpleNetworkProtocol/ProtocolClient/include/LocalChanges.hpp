#pragma once

#include <cstdint>
#include <ctime>
#include <fuse3/fuse_lowlevel.h>
#include <optional>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>

#include "LocalChange.hpp"

namespace FastTransport::FileSystem {
class FileTree;
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Client, main queue: changes of names and attributes the client makes in its
// own tree, answers at once and sends without waiting. The connection keeps the
// order, so the server makes them before anything the client asks later.
class LocalChanges {
public:
    // The Leaf of a FUSE inode, the root included.
    static FileSystem::Leaf* ToLeaf(FileSystem::FileTree* tree, fuse_ino_t inode);
    // The inode the server knows it by.
    static std::uint64_t WireInode(const FileSystem::Leaf& leaf);
    static timespec Now();

    // Whether the entries of `directory` may be changed without waiting.
    static bool CanChange(const FileSystem::FileTree* tree, const FileSystem::Leaf* directory);
    // The same for the attributes of `leaf`, which are `known`: only the owner
    // may change them, and that is the server's user or anyone if it is root.
    static bool CanSetAttributes(const FileSystem::FileTree* tree, const FileSystem::Leaf& leaf, const struct stat& known);

    struct NewEntry {
        std::string name;
        mode_t mode;
        uid_t uid;
        gid_t gid;
        // Of a symbolic link.
        std::string linkTarget;
    } __attribute__((aligned(128)));
    // Creates a file, a directory or a symbolic link in the client's tree. nullopt if the server
    // has to: the name may be taken, or the client does not know what the new
    // file will look like. Otherwise `change` holds the Leaf, and the
    // reply takes the kernel's reference to it.
    static std::optional<fuse_entry_param> Create(FileSystem::FileTree* tree, fuse_ino_t parent, const NewEntry& entry, const timespec& now, LocalChange& change);
    // Gives the file one more name; nullopt if the server has to. As Create.
    static std::optional<fuse_entry_param> Link(FileSystem::FileTree* tree, FileSystem::Leaf* leaf, FileSystem::Leaf* parent, const std::string& name, const timespec& now, LocalChange& change);
    // The Leaf at `name`, if it can be removed or renamed without waiting.
    static std::shared_ptr<FileSystem::Leaf> FindChangeable(FileSystem::Leaf& directory, const std::string& name);

    // The change is being sent.
    static void Begin(FileSystem::FileTree& tree, LocalChange& change);
    // It was answered.
    static void End(FileSystem::FileTree& tree, const LocalChange& change);
    // The server refused it: puts the tree right as far as possible. The error
    // is reported by fsync and close of the file and by fsync of the directory.
    static void Refuse(FileSystem::FileTree& tree, const LocalChange& change, int error);
};

} // namespace FastTransport::TaskQueue
