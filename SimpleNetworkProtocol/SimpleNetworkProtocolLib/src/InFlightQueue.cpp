#include "InFlightQueue.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <list>
#include <mutex>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "Sample.hpp"
#include "SpeedController.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {

InFlightQueue::InFlightQueue(const std::shared_ptr<ConnectionContext>& context)
    : _speedController(context)
{
}
std::pair<IPacket::List, IPacket::List> InFlightQueue::AddQueue(OutgoingPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    IPacket::List freePackets;
    IPacket::List freeInternalPackets;
    std::unordered_set<SeqNumberType> receivedAcks;
    std::unordered_map<SeqNumberType, OutgoingPacket> queue;

    {
        const std::scoped_lock lock(_receivedAcksMutex);
        receivedAcks.swap(_receivedAcks);
    }

    const auto now = clock::now();
    size_t servicePacketNumber = 0;
    size_t doubleSentPacketNumber = 0;
    for (auto&& packet : packets) {
        if (packet.NeedAck()) {
            const SeqNumberType packetNumber = packet.GetPacket()->GetSeqNumber();
            const auto& ack = receivedAcks.find(packetNumber);
            if (ack == receivedAcks.end()) {
                queue[packetNumber] = std::move(packet);
            } else {
                doubleSentPacketNumber++;
                _speedController.OnAck(packet.GetStamp(), packet.GetSendTime(), now);
                receivedAcks.erase(ack);
                freePackets.push_back(std::move(packet.GetPacket()));
            }
        } else {
            servicePacketNumber++;
            freeInternalPackets.push_back(std::move(packet.GetPacket()));
        }
    }

    _samples.emplace_back(std::move(queue), servicePacketNumber, doubleSentPacketNumber);

    {
        const std::scoped_lock lock(_receivedAcksMutex);
        _receivedAcks.merge(std::move(receivedAcks));
    }

    return { std::move(freeInternalPackets), std::move(freePackets) };
}

void InFlightQueue::SetLastAck(SeqNumberType lastAck)
{
    _lastAckNumber = std::max<SeqNumberType>(_lastAckNumber, lastAck);
}

void InFlightQueue::AddAcks(std::span<SeqNumberType> acks)
{
    const std::scoped_lock lock(_receivedAcksMutex);
    _receivedAcks.insert(acks.begin(), acks.end());
}

IPacket::List InFlightQueue::ProcessAcks()
{
    IPacket::List freePackets;

    std::unordered_set<SeqNumberType> receivedAcks;

    {
        const std::scoped_lock lock(_receivedAcksMutex);
        receivedAcks = std::exchange(_receivedAcks, std::unordered_set<SeqNumberType>());
    }

    const SeqNumberType lastAck = _lastAckNumber;
    for (auto& sample : _samples) {
        freePackets.splice(sample.ProcessAcks(receivedAcks, lastAck, _speedController));
    }
    _speedController.OnAcksEnd(clock::now());

    {
        const std::scoped_lock lock(_receivedAcksMutex);
        _receivedAcks.merge(std::move(receivedAcks));
    }

    return freePackets;
}

OutgoingPacket::List InFlightQueue::CheckTimeouts()
{
    OutgoingPacket::List needToSend;

    for (auto& sample : _samples) {
        needToSend.splice(sample.CheckTimeouts(_speedController));
    }
    _speedController.OnLostEnd();

    _samples.remove_if([](const auto& sample) { return sample.IsDead(); });

    return needToSend;
}

std::size_t InFlightQueue::GetNumberPacketToSend()
{
    return _speedController.GetAllowance(clock::now());
}

void InFlightQueue::OnSend(OutgoingPacket::List& packets)
{
    const auto stamp = _speedController.OnSend(packets.size(), clock::now());
    for (auto& packet : packets) {
        packet.SetStamp(stamp);
    }
}

IPacket::List InFlightQueue::GetAllPackets()
{
    IPacket::List freePackets;
    for (auto& sample : _samples) {
        freePackets.splice(sample.FreePackets());
    }

    return freePackets;
}

} // namespace FastTransport::Protocol
