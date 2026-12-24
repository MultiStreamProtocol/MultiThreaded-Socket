#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// A request that may block on the disk: ExecuteResponse runs on a disk queue,
// after every request that came before has run, unless it overtakes them. Requests
// that came later may run before it.
//
// One that changes files (ChangesFiles) runs on the queue of the writes instead:
// later requests wait for it (RequestLane). It must not touch the FileTree beyond
// what is safe on any thread.
class ResponseDiskJob : public ResponseFuseNetworkJob {
public:
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;
    // Main queue. Reads the request from the message; before
    // GetWriterPacketsNeeded and ExecuteResponse.
    virtual void ReadRequest() = 0;
    // Requests that must be done before this one, if it overtakes the others.
    [[nodiscard]] virtual std::span<const std::uint64_t> GetNeededRequests() const { return {}; }
    // Send packets the reply needs.
    [[nodiscard]] virtual std::size_t GetWriterPacketsNeeded() const = 0;
};

} // namespace FastTransport::TaskQueue
