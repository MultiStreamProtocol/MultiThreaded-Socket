#pragma once

#include <stop_token>

#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// The answer to RequestDirectoryJob: the client's tree takes what is in the directory. The
// kernel hears nothing of it.
class ResponseDirectoryInJob : public ResponseInFuseNetworkJob {
public:
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;
};

} // namespace FastTransport::TaskQueue
