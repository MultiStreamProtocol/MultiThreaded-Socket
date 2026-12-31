#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "MessageReader.hpp"
#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// The reply to fsync: the server's error, or that of an earlier write.
class ResponseFsyncInJob : public ResponseInFuseNetworkJob {
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;

public:
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;
    Message OnFailed(ITaskScheduler& scheduler, FileTree& fileTree) override { return ExecuteAsBad(scheduler, fileTree); }
};
} // namespace FastTransport::TaskQueue
