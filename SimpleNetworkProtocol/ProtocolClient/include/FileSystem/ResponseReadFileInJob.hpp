#pragma once

#include <cstdint>
#include <optional>
#include <stop_token>

#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

class ITaskScheduler;

class ResponseReadFileInJob : public ResponseInFuseNetworkJob {
public:
    // Not for a block fetch: it only hands the block to the shard of the file. The block
    // may come there before a change the server told of earlier. That is the same as if it had
    // been sent earlier: the change drops it then.
    [[nodiscard]] bool NeedsMainQueue() override;
    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;

private:
    [[nodiscard]] std::uint64_t ReadRequestId();

    std::optional<std::uint64_t> _requestId;
};
} // namespace FastTransport::TaskQueue
