#include "InFlightQueue.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <memory>
#include <mutex>
#include <span>
#include <utility>
#include <vector>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "SpeedController.hpp"

namespace FastTransport::Protocol {

InFlightQueue::InFlightQueue(const std::shared_ptr<ConnectionContext>& context)
    : _speedController(context)
{
}

IPacket::Ptr InFlightQueue::Acknowledge(OutgoingPacket& packet, clock::time_point now)
{
    _speedController.OnAck(packet.GetStamp(), packet.GetSendTime(), now);
    return std::move(packet.GetPacket());
}

void InFlightQueue::GrowUpTo(SeqNumberType end)
{
    if (end <= _end) {
        return;
    }
    std::size_t size = std::max(_places.packets.size(), MinPlaces);
    while (size < static_cast<std::size_t>(end - _begin)) {
        size *= 2;
    }
    if (size != _places.packets.size()) {
        Places places { .packets = std::vector<OutgoingPacket>(size), .acked = std::vector<char>(size) };
        for (SeqNumberType number = _begin; number != _end; ++number) {
            const std::size_t place = number & (size - 1);
            places.packets[place] = std::move(_places.packets[GetPlace(number)]);
            places.acked[place] = _places.acked[GetPlace(number)];
        }
        _places = std::move(places);
    }
    _end = end;
}

std::pair<IPacket::List, IPacket::List> InFlightQueue::AddQueue(OutgoingPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    IPacket::List freePackets;
    IPacket::List freeInternalPackets;

    const auto now = clock::now();
    for (auto&& packet : packets) {
        if (!packet.NeedAck()) {
            freeInternalPackets.push_back(std::move(packet.GetPacket()));
            continue;
        }
        const SeqNumberType number = packet.GetPacket()->GetSeqNumber();
        assert(number < _end); // OnSend was told
        if (number < _begin || _places.acked[GetPlace(number)] != 0) {
            freePackets.push_back(Acknowledge(packet, now));
            continue;
        }
        _places.packets[GetPlace(number)] = std::move(packet);
        ++_count;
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
    _receivedAcks.insert(_receivedAcks.end(), acks.begin(), acks.end());
}

IPacket::List InFlightQueue::ProcessAcks()
{
    IPacket::List freePackets;

    _acks.clear();
    {
        const std::scoped_lock lock(_receivedAcksMutex);
        _acks.swap(_receivedAcks);
    }

    const auto now = clock::now();
    const auto free = [&](std::size_t place) {
        auto& packet = _places.packets[place];
        if (packet.GetPacket() == nullptr) {
            return false;
        }
        freePackets.push_back(Acknowledge(packet, now));
        --_count;
        return true;
    };

    const SeqNumberType lastAck = _lastAckNumber;
    for (; _begin != _end && _begin <= lastAck; ++_begin) {
        const std::size_t place = GetPlace(_begin);
        (void)free(place);
        _places.acked[place] = 0;
    }
    for (const SeqNumberType number : _acks) {
        // Nothing was sent past the end: the other side is wrong.
        if (number >= _begin && number < _end && !free(GetPlace(number))) {
            _places.acked[GetPlace(number)] = 1;
        }
    }
    _speedController.OnAcksEnd(now);

    return freePackets;
}

OutgoingPacket::List InFlightQueue::CheckTimeouts()
{
    OutgoingPacket::List needToSend;

    const auto now = clock::now();
    std::size_t left = _count;
    for (SeqNumberType number = _begin; left > 0; ++number) {
        auto& packet = _places.packets[GetPlace(number)];
        if (packet.GetPacket() == nullptr) {
            continue;
        }
        --left;
        if (_speedController.CheckLost(packet.GetSendTime(), now)) {
            needToSend.push_back(std::move(packet));
            --_count;
        }
    }
    _speedController.OnLostEnd();

    return needToSend;
}

std::size_t InFlightQueue::GetNumberPacketToSend()
{
    return _speedController.GetAllowance(clock::now());
}

void InFlightQueue::OnSend(OutgoingPacket::List& packets)
{
    const auto stamp = _speedController.OnSend(packets.size(), clock::now());
    SeqNumberType end = _end;
    for (auto& packet : packets) {
        packet.SetStamp(stamp);
        end = std::max(end, packet.GetPacket()->GetSeqNumber() + 1);
    }
    GrowUpTo(end);
}

IPacket::List InFlightQueue::GetAllPackets()
{
    IPacket::List freePackets;
    for (SeqNumberType number = _begin; _count > 0; ++number) {
        if (auto& packet = _places.packets[GetPlace(number)].GetPacket(); packet != nullptr) {
            freePackets.push_back(std::move(packet));
            --_count;
        }
    }

    return freePackets;
}

} // namespace FastTransport::Protocol
