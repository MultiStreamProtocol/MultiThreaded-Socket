#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"

namespace FastTransport::Protocol {

class ISendQueue {
public:
    ISendQueue() = default;
    ISendQueue(const ISendQueue&) = default;
    ISendQueue(ISendQueue&&) = default;
    ISendQueue& operator=(const ISendQueue&) = default;
    ISendQueue& operator=(ISendQueue&&) = default;
    virtual ~ISendQueue() = default;

    // With needAck the packets are one message.
    virtual void SendPackets(IPacket::List&& packets, bool needAck) = 0;
    // A message that goes ahead of those nothing of which was sent yet.
    virtual void SendUrgentPackets(IPacket::List&& packets) = 0;
    // Those of the messages nothing of which was sent yet that have these IDs
    // become urgent, in the order they have (IConnection::SendHurrying).
    virtual void Hurry(std::span<const std::uint64_t> messages) = 0;
    virtual void ReSendPackets(OutgoingPacket::List&& packets) = 0;
    [[nodiscard]] virtual OutgoingPacket::List GetPacketsToSend(size_t size) = 0;
    // Whether there are packets GetPacketsToSend did not give yet.
    [[nodiscard]] virtual bool HasPacketsToSend() const = 0;
    [[nodiscard]] virtual OutgoingPacket::List GetServicePacketsToSend() = 0;
    // The other side refuses packets from this sequence number on. Any thread.
    virtual void SetWindowEnd(SeqNumberType end) = 0;
    // Begins a new stream of packets (send thread). Returns the data packets not
    // sent yet; the service packets are left in `service`.
    [[nodiscard]] virtual IPacket::List Reset(IPacket::List& service) = 0;
};
} // namespace FastTransport::Protocol
