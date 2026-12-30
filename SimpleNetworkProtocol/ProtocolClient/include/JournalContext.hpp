#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "FileKind.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// What a server that never heard of the client must be told before a change,
// so that the IDs in the request mean something.
struct JournalContext {
    // A file or directory, where it is when the server gets the request.
    struct Place {
        std::uint64_t inode;
        std::uint64_t parent;
        FileKind kind;
        std::string name;
    } __attribute__((aligned(64)));
    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    // Parents first.
    std::vector<Place> places;
    // Open for writing.
    FileSystem::RemoteFileId file = FileSystem::RemoteFileId::Invalid;
    std::uint64_t fileInode = 0;
    // What the request itself makes.
    std::uint64_t createdInode = 0;
    FileSystem::RemoteFileId createdFile = FileSystem::RemoteFileId::Invalid;

    // A rename takes the entry from here.
    std::uint64_t renamedParent = 0;
    std::string renamedName;
    // It is not done in the client's tree until the answer.
    bool renameWaits = false;

    // The places of `leaf` and the directories it is in.
    void Need(const FileSystem::Leaf& leaf);
    // Nothing was needed: the request does not go into the journal.
    [[nodiscard]] bool Empty() const noexcept { return !needed; }

    // Of Need; not in the journal.
    bool needed = false;
    const FileSystem::Leaf* lastParent = nullptr;
    // NOLINTEND(misc-non-private-member-variables-in-classes)
} __attribute__((aligned(128)));

} // namespace FastTransport::TaskQueue
