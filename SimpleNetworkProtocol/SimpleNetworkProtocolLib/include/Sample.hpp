#pragma once

#include <chrono>
#include <cstddef>
#include <unordered_map>
#include <unordered_set>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "SpeedController.hpp"

namespace FastTransport::Protocol {
class Sample {
    using clock = std::chrono::steady_clock;

public:
    explicit Sample(std::unordered_map<SeqNumberType, OutgoingPacket>&& packets, size_t servicePacketNumber, size_t doubleSentPacketNumber);
    IPacket::List ProcessAcks(std::unordered_set<SeqNumberType>& acks, SeqNumberType lastAckNumber, SpeedController& speed);
    OutgoingPacket::List CheckTimeouts(SpeedController& speed);

    bool IsDead() const;

    IPacket::List FreePackets();

private:
    std::unordered_map<SeqNumberType, OutgoingPacket> _packets;
    size_t _servicePacketNumber;
    size_t _doubleSentPacketNumber;
};
} // namespace FastTransport::Protocol