#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>

#include "ResponseFuseNetworkJob.hpp"
#include "WrittenPlace.hpp"

namespace FastTransport::TaskQueue {

// A request that may block on the disk: ExecuteResponse runs on a disk queue,
// after every request that came before has run, unless it overtakes them. Requests
// that came later may run before it.
//
// One that changes files (ChangesFiles) runs on a queue of the writes instead: later
// requests wait for it, save for some writes (RequestLane). It must not
// touch the FileTree beyond what is safe on any thread.
class ResponseDiskJob : public ResponseFuseNetworkJob {
public:
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;
    // Main queue. Reads the request from the message; before
    // GetWriterPacketsNeeded and ExecuteResponse.
    virtual void ReadRequest() = 0;
    // Requests that must be done before this one, if it overtakes the others.
    [[nodiscard]] virtual std::span<const std::uint64_t> GetNeededRequests() const { return {}; }
    // Main queue, for one that changes files. By default no other write runs at the
    // same time.
    [[nodiscard]] virtual WrittenPlace GetWrittenPlace(FileTree& /*fileTree*/) const { return {}; }
    // Send packets the reply needs.
    [[nodiscard]] virtual std::size_t GetWriterPacketsNeeded(std::size_t payloadSize) const = 0;
    // Whether the client may take the answer before those sent earlier (MessageWriter::AnyOrderBit).
    [[nodiscard]] virtual bool IsAnswerForAnyOrder() const { return false; }
    // After ExecuteResponse: what is left to do for the disk, null if nothing. No
    // request waits for it, and it may never run. It must not need the job.
    using FollowUp = std::move_only_function<void()>;
    [[nodiscard]] virtual FollowUp TakeFollowUp() { return {}; }
};

} // namespace FastTransport::TaskQueue
