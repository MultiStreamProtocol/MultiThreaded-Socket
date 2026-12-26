#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <stop_token>

#include "IPacket.hpp"
#include "MessageWriter.hpp"

namespace FastTransport::TaskQueue {

// Main queue: sends messages that are no requests of an application.
class IMessageSender {
public:
    IMessageSender() = default;
    IMessageSender(const IMessageSender&) = delete;
    IMessageSender(IMessageSender&&) = delete;
    IMessageSender& operator=(const IMessageSender&) = delete;
    IMessageSender& operator=(IMessageSender&&) = delete;
    virtual ~IMessageSender() = default;

    // Sends what `write` writes, at most `packets`. Nothing after `stop` or
    // when the connection is closed.
    virtual void SendMessage(const std::stop_token& stop, std::uint64_t messageId, std::size_t packets, const std::function<void(Protocol::MessageWriter&)>& write) = 0;
    // A message that is written already.
    virtual void SendPackets(Protocol::IPacket::List&& packets) = 0;
};

} // namespace FastTransport::TaskQueue
