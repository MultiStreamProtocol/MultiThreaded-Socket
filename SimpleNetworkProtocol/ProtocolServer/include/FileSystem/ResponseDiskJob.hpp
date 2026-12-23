#pragma once

#include <cstddef>
#include <memory>

#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// A request that may block on the disk: ExecuteResponse runs on a disk queue,
// after every request that came before has run on the main queue. Requests that
// came later may run before it.
class ResponseDiskJob : public ResponseFuseNetworkJob {
public:
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;
    // Main queue. Reads the request from the message; before
    // GetWriterPacketsNeeded and ExecuteResponse.
    virtual void ReadRequest() = 0;
    // Send packets the reply needs.
    [[nodiscard]] virtual std::size_t GetWriterPacketsNeeded() const = 0;
};

} // namespace FastTransport::TaskQueue
