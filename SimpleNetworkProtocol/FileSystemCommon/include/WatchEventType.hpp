#pragma once

namespace FastTransport::FileSystem {

// Wire-protocol enum shared between the server (which produces these from
// inotify events) and the client (which receives them via the network as
// NotifyInvalEntry/NotifyInvalInode messages). Keep additions append-only.
enum class WatchEventType {
    Modified,
    Created,
    Deleted,
    MovedFrom,
    MovedTo,
    // The kernel dropped events: anything may have changed. No path.
    Overflow,
};

} // namespace FastTransport::FileSystem
