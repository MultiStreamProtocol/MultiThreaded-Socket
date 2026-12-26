#pragma once

#include <memory>
#include <set>

#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// A session with the server begins (NotifySession). If the server's operating
// system was started anew since the last one, it may have lost what it had
// done but not written to its disk: the next fsync or close of those files
// fails with EIO. That holds for what it had answered, and for what it only
// noted as done (RequestProgress): it will answer that without doing it again.
// The error may be false: the client cannot tell what reached the disk.
//
// Not noticed: metadata changes lost that way (create, rename, unlink), truncates
// that were answered, changes of an earlier client that JournalReplay::Continue
// drops as done, and a crash before the first NotifySession.
class NotifySessionJob : public ResponseInFuseNetworkJob {
public:
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;

private:
    // `lost`: the files with changes that are done and not answered. Those with
    // answered ones are added.
    static void ReportLostWrites(FileTree& fileTree, std::set<std::shared_ptr<Leaf>> lost);
};

} // namespace FastTransport::TaskQueue
