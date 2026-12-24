#pragma once

#include <cstdint>
#include <optional>
#include <vector>

#include "IPacket.hpp"
#include "WriteNetworkJob.hpp"

namespace FastTransport::TaskQueue {

class ITaskScheduler;

class SendMessageJob : public WriteNetworkJob {
    using Message = Protocol::IPacket::List;

public:
    static std::unique_ptr<WriteNetworkJob> Create(Message&& message);

    explicit SendMessageJob(Message&& message);
    // Dropped if another session has begun (IConnection::SendInSession).
    SendMessageJob(Message&& message, std::uint32_t session);
    // One that goes ahead of those that wait (IConnection::SendUrgent).
    // Takes along the messages it needs (IConnection::SendHurrying).
    static std::unique_ptr<WriteNetworkJob> CreateUrgent(Message&& message, std::uint32_t session, std::vector<std::uint64_t>&& needed);

    void ExecuteWriteNetwork(std::stop_token stop, ITaskScheduler& scheduler, Protocol::IConnection& connection) override;

private:
    Message _message;
    std::optional<std::uint32_t> _session;
    bool _urgent = false;
    std::vector<std::uint64_t> _needed;
};

} // namespace FastTransport::TaskQueue
