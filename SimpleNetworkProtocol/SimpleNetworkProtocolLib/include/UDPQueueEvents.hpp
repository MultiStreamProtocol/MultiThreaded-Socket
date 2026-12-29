#pragma once

namespace FastTransport::Protocol {

class UDPQueueEvents {
public:
    UDPQueueEvents() = default;
    UDPQueueEvents(const UDPQueueEvents&) = default;
    UDPQueueEvents(UDPQueueEvents&&) = delete;
    UDPQueueEvents& operator=(const UDPQueueEvents&) = default;
    UDPQueueEvents& operator=(UDPQueueEvents&&) = delete;
    virtual ~UDPQueueEvents() = default;

    virtual void OnOutgoingPackets() = 0;
    // A thread of a socket has added packets to those that TakeReceived returns.
    virtual void OnIncomingPackets() = 0;
};

} // namespace FastTransport::Protocol
