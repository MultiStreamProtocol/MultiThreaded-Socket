#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "Leaf.hpp"

namespace FastTransport::TaskQueue {

// Client, main queue: what a request changed in the client's tree before the
// server had it (RequestLog keeps it until the answer). If the server refuses
// the request, or is started anew, the client must know how things were.
struct LocalChange {
    enum class Kind : std::uint8_t {
        None,
        Create, // `leaf` at `parent`/`name`
        Remove, // `leaf` was at `parent`/`name`
        Rename, // `leaf` went from `parent`/`name` to `newParent`/`newName`, where `replaced` was
        SetAttributes, // of `leaf`
        Link, // `leaf` got the name `parent`/`name` too
    };

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes): plain data
    Kind kind = Kind::None;
    std::shared_ptr<FileSystem::Leaf> leaf;
    std::shared_ptr<FileSystem::Leaf> parent;
    std::string name;
    std::shared_ptr<FileSystem::Leaf> newParent;
    std::string newName;
    std::shared_ptr<FileSystem::Leaf> replaced;
    // SetAttributes: with a new size.
    bool truncates = false;
    // ClientSession::NextChange when it was made, for ClientMetadata::ChangedSince.
    std::uint64_t changes = 0;
    // Whatever the kind, None too: the file whose data the request changes. A
    // server whose system went down may have lost that (NotifySessionJob).
    std::shared_ptr<FileSystem::Leaf> written;
    // NOLINTEND(misc-non-private-member-variables-in-classes)

    [[nodiscard]] bool Empty() const noexcept { return kind == Kind::None; }
} __attribute__((aligned(128)));

} // namespace FastTransport::TaskQueue
