#pragma once

#include <cstddef>
#include <span>
#include <utility>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"

namespace FastTransport::Protocol {
class SpeedController;

class IInFlightQueue {
public:
    IInFlightQueue() = default;
    IInFlightQueue(const IInFlightQueue&) = default;
    IInFlightQueue(IInFlightQueue&&) = default;
    IInFlightQueue& operator=(const IInFlightQueue&) = default;
    IInFlightQueue& operator=(IInFlightQueue&&) = default;
    virtual ~IInFlightQueue() = default;

    [[nodiscard]] virtual std::pair<IPacket::List, IPacket::List> AddQueue(OutgoingPacket::List&& packets) = 0;
    virtual void SetLastAck(SeqNumberType lastAck) = 0;
    virtual void AddAcks(std::span<SeqNumberType> acks) = 0;
    [[nodiscard]] virtual IPacket::List ProcessAcks() = 0;
    struct Repeated {
        OutgoingPacket::List lost;
        // Of packets that were lost before: these may get lost as well.
        OutgoingPacket::List copies;
    } __attribute__((aligned(128)));
    [[nodiscard]] virtual Repeated CheckTimeouts() = 0;
    [[nodiscard]] virtual size_t GetNumberPacketToSend() = 0;
    // These go now. Fewer than allowed: there is no more to send.
    virtual void OnSend(OutgoingPacket::List& packets) = 0;
    // More may be sent soon, though no ack comes.
    [[nodiscard]] virtual bool WaitsForTime() const = 0;
    [[nodiscard]] virtual IPacket::List GetAllPackets() = 0;
    [[nodiscard]] virtual const SpeedController& GetSpeedController() const = 0;
};
} // namespace FastTransport::Protocol
