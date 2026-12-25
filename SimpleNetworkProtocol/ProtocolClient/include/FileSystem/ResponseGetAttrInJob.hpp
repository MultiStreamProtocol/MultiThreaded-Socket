#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "MessageReader.hpp"
#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

class ResponseGetAttrInJob : public ResponseInFuseNetworkJob {
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;

public:
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;

private:
    // To a setattr the client made itself (RequestSetAttrJob::SetLocally).
    void TakeLocalAnswer(ITaskScheduler& scheduler, FileTree& fileTree, int error);
};
} // namespace FastTransport::TaskQueue
