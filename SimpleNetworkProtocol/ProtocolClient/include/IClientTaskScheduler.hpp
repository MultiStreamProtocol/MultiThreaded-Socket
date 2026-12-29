#pragma once

#include <cstdint>
#include <memory>
#include <set>
#include <stop_token>

#include "ITaskScheduler.hpp"
#include "PendingRequests.hpp"
#include "PendingSyncs.hpp"
#include "SendPool.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::FileCache {
class ReadReplyJob;
} // namespace FastTransport::FileCache

namespace FastTransport::TaskQueue {

class FuseNetworkJob;
class ResponseInFuseNetworkJob;

class IClientTaskScheduler : public virtual ITaskScheduler {
public:
    IClientTaskScheduler() = default;
    IClientTaskScheduler(const IClientTaskScheduler&) = delete;
    IClientTaskScheduler(IClientTaskScheduler&&) = delete;
    IClientTaskScheduler& operator=(const IClientTaskScheduler&) = delete;
    IClientTaskScheduler& operator=(IClientTaskScheduler&&) = delete;
    ~IClientTaskScheduler() override = default;

    virtual void ScheduleFuseNetworkJob(std::unique_ptr<FuseNetworkJob>&& job) = 0;
    virtual void ScheduleResponseInFuseNetworkJob(std::unique_ptr<ResponseInFuseNetworkJob>&& job) = 0;
    // Sends the file times set on the client only to the server, after the
    // requests scheduled before (see FlushTimesJob).
    virtual void ScheduleFlushTimes() = 0;
    // Any thread. In no order.
    virtual void ScheduleReadReply(std::unique_ptr<FileCache::ReadReplyJob>&& job) = 0;
    // Any thread: the answer to this request cannot be used. The application that
    // waits for it, if any, gets EIO.
    virtual void FailRequest(std::uint64_t /*requestId*/) { }

    // Main queue: the server answered the client's hello. If it was started anew,
    // its last run had done every request up to `done` and begun `begun`
    // (see MessageType::NotifySession).
    virtual void OnServerReady(std::stop_token /*stop*/, std::uint64_t /*done*/, std::uint64_t /*begun*/) { }

    // Main queue, before OnServerReady with the same `done`: the files whose data
    // is changed by requests the server has done and not answered.
    [[nodiscard]] virtual std::set<std::shared_ptr<FileSystem::Leaf>> GetUnansweredWrites(std::uint64_t /*done*/) const { return {}; }

    // The packets for what is sent to the server, for any thread: a write takes
    // them before it comes to the main queue. Null in tests that send nothing.
    [[nodiscard]] virtual std::shared_ptr<Protocol::SendPool> GetSendPool() { return nullptr; }

    [[nodiscard]] FileSystem::PendingSyncs& GetPendingSyncs() noexcept { return _pendingSyncs; }
    // Main queue.
    [[nodiscard]] FileSystem::PendingRequests& GetPendingRequests() noexcept { return _pendingRequests; }

private:
    FileSystem::PendingSyncs _pendingSyncs;
    FileSystem::PendingRequests _pendingRequests;
};

} // namespace FastTransport::TaskQueue
