#pragma once

namespace FastTransport::FileSystem {

// What InotifyWatcher reports to ProcessInotifyEventJob. Only on the server: the client
// gets NotifyInvalEntry and NotifyInvalInode messages.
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
