#pragma once

#include <stop_token>

#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

class ITaskScheduler;

class ResponseReadFileInJob : public ResponseInFuseNetworkJob {
public:
    // It only hands the block to the shard of the file. The block
    // may come there before a change the server told of earlier. That is the same as if it had
    // been sent earlier: the change drops it then.
    [[nodiscard]] bool NeedsMainQueue() override { return false; }
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;
    Message OnFailed(ITaskScheduler& scheduler, FileTree& fileTree) override { return ExecuteAsBad(scheduler, fileTree); }
};
} // namespace FastTransport::TaskQueue
