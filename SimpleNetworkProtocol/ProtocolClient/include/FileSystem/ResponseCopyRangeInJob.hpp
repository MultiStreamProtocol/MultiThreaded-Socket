#pragma once

#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

class ResponseCopyRangeInJob : public ResponseInFuseNetworkJob {
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;

public:
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;
    Message OnFailed(ITaskScheduler& scheduler, FileTree& fileTree) override { return ExecuteAsBad(scheduler, fileTree); }
};
} // namespace FastTransport::TaskQueue
