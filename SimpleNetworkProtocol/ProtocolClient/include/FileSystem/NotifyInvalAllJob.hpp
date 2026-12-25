#pragma once

#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// The server lost change notifications (NotifyInvalAll). Everything the client
// knows is asked from the server again when it is needed. Cached data is kept:
// it is dropped if the file's mtime turns out to be another
// (ClientMetadata::NoteServerMtime).
class NotifyInvalAllJob : public ResponseInFuseNetworkJob {
public:
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;
    // Main queue.
    static void InvalidateAll(FileTree& fileTree);
};

} // namespace FastTransport::TaskQueue
