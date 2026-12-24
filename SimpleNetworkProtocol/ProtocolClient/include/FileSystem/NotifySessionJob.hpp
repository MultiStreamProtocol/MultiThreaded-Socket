#pragma once

#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// A session with the server begins (NotifySession). If the server's operating
// system was started anew since the last one, it may have lost what it had
// answered but not written to its disk: the next fsync or close of those files
// fails with EIO.
class NotifySessionJob : public ResponseInFuseNetworkJob {
public:
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;

private:
    static void ReportLostWrites(FileTree& fileTree);
};

} // namespace FastTransport::TaskQueue
