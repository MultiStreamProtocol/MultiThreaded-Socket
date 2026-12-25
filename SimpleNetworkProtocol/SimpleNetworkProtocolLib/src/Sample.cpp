#include "Sample.hpp"

#include <chrono>
#include <cstddef>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "SpeedController.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {

Sample::Sample(std::unordered_map<SeqNumberType, OutgoingPacket>&& packets, size_t servicePacketNumber, size_t doubleSentPacketNumber)
    : _packets(std::move(packets))
    , _servicePacketNumber(servicePacketNumber)
    , _doubleSentPacketNumber(doubleSentPacketNumber)
{
}

IPacket::List Sample::ProcessAcks(std::unordered_set<SeqNumberType>& acks, SeqNumberType lastAckNumber, SpeedController& speed)
{
    const auto now = clock::now();
    IPacket::List freePackets;
    for (auto packet = _packets.begin(); packet != _packets.end();) {
        if (packet->first <= lastAckNumber) {

            speed.OnAck(packet->second.GetStamp(), packet->second.GetSendTime(), now);

            freePackets.push_back(std::move(packet->second.GetPacket()));
            packet = _packets.erase(packet);
        } else {
            ++packet;
        }
    }

    for (auto ack = acks.begin(); ack != acks.end();) {
        if (*ack <= lastAckNumber) {
            ack = acks.erase(ack);
            continue;
        }

        const auto packet = _packets.find(*ack);
        if (packet != _packets.end()) {

            speed.OnAck(packet->second.GetStamp(), packet->second.GetSendTime(), now);

            freePackets.push_back(std::move(packet->second.GetPacket()));
            _packets.erase(packet);
            ack = acks.erase(ack);

        } else {
            ack++;
        }
    }

    return freePackets;
}

OutgoingPacket::List Sample::CheckTimeouts(SpeedController& speed)
{
    OutgoingPacket::List needToSend;

    if (_packets.empty()) {
        return needToSend;
    }

    const clock::time_point now = clock::now();
    for (auto iterator = _packets.begin(); iterator != _packets.end();) {
        OutgoingPacket&& packet = std::move(iterator->second);
        if (speed.CheckLost(packet.GetSendTime(), now)) {

            needToSend.push_back(std::move(packet));
            iterator = _packets.erase(iterator);

        } else {
            iterator++;
        }
    }

    return needToSend;
}

bool Sample::IsDead() const
{
    const bool isEmpty = _packets.empty();
    return isEmpty;
}

IPacket::List Sample::FreePackets()
{
    IPacket::List freePackets;

    for (auto& [seqNumber, outgoingPacket] : _packets) {
        freePackets.push_back(std::move(outgoingPacket.GetPacket()));
    }

    _packets.clear();

    return freePackets;
}
} // namespace FastTransport::Protocol
