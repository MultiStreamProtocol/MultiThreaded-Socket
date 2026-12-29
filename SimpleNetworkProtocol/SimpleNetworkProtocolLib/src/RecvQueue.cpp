#include "RecvQueue.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cstddef>
#include <iterator>
#include <mutex>
#include <span>
#include <utility>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "PacketNumber.hpp"
#include "RecvQueueStatus.hpp"

namespace FastTransport::Protocol {

RecvQueue::RecvQueue()
    : RecvQueue(FirstPacketNumber)
{
}

RecvQueue::RecvQueue(PacketNumber first)
    : _queue(QueueSize)
    , _beginFullRecievedAck(first)
    , _creditEnd(first + InitialWindow)
    , _announcedEnd(first + InitialWindow)
{
}

std::pair<RecvQueueStatus, IPacket::Ptr> RecvQueue::AddPacket(IPacket::Ptr&& packet)
{
    ZoneScopedN("RecvQueue::AddPacket");
    const PacketNumber packetNumber = FromWire(packet->GetSeqNumber(), _beginFullRecievedAck);

    if (packetNumber < _beginFullRecievedAck) {
        {
            const std::scoped_lock lock(_selectiveAcksMutex);
            _selectiveAcks.push_back(packetNumber);
        }

        return { RecvQueueStatus::Duplicated, std::move(packet) };
    }

    if (packetNumber >= GetWindowEnd()) {
        _refused = true;
        return { RecvQueueStatus::Full, std::move(packet) };
    }

    {
        const std::scoped_lock lock(_selectiveAcksMutex);
        _selectiveAcks.push_back(packetNumber);
    }

    auto& queuePacket = _queue[packetNumber % QueueSize];
    if (queuePacket) {
        return { RecvQueueStatus::Duplicated, std::move(packet) };
    }

    queuePacket = std::move(packet);
    _held.store(_held.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    return { RecvQueueStatus::New, nullptr };
}

void RecvQueue::ProccessUnorderedPackets()
{
    ZoneScopedN("RecvQueue::ProccessUnorderedPackets");
    IPacket::List data;
    while (true) {
        auto& nextPacket = _queue[_beginFullRecievedAck % QueueSize];
        if (!nextPacket) {
            break;
        }

        data.push_back(std::move(nextPacket));
        _beginFullRecievedAck++;
    }

    if (!data.empty()) {
        _held.store(_held.load(std::memory_order_relaxed) - data.size(), std::memory_order_relaxed);
        _data.LockedSplice(std::move(data));
        _data.NotifyAll();
    }
}

void RecvQueue::AddCredit(std::size_t packets)
{
    _creditEnd += packets;
}

IPacket::List RecvQueue::Reset()
{
    IPacket::List packets;
    for (auto& packet : _queue) {
        if (packet) {
            packets.push_back(std::move(packet));
        }
    }
    _held.store(0, std::memory_order_relaxed);
    {
        const std::scoped_lock lock(_selectiveAcksMutex);
        _selectiveAcks.clear();
    }
    // Everything before _beginFullRecievedAck went to the application.
    _creditEnd -= _beginFullRecievedAck - FirstPacketNumber;
    _beginFullRecievedAck = FirstPacketNumber;
    _announcedEnd = FirstPacketNumber + InitialWindow;
    _refused = false;
    _outOfOrderLogged = false;
    return packets;
}

PacketNumber RecvQueue::GetWindowEnd() const
{
    return std::min<PacketNumber>(_creditEnd, _beginFullRecievedAck + QueueSize);
}

bool RecvQueue::NeedsWindowUpdate() const
{
    return _refused || GetWindowEnd() - _announcedEnd >= MinWindowUpdate;
}

PacketNumber RecvQueue::AnnounceWindow()
{
    _refused = false;
    _announcedEnd = GetWindowEnd();
    return _announcedEnd;
}

LockedList<IPacket::Ptr>& RecvQueue::GetUserData()
{
    return _data;
}

std::span<const PacketNumber> RecvQueue::TakeSelectiveAcks()
{
    // The packet with the last ones may get lost, and what they are for would be sent twice.
    // With no gap before them the number of the last ack tells it.
    _repeatedAcks.clear();
    const PacketNumber lastAck = GetLastAck();
    std::ranges::copy_if(std::span(_takenAcks).first(_newAcks), std::back_inserter(_repeatedAcks), [lastAck](PacketNumber number) { return number > lastAck; });
    _takenAcks.clear();

    {
        const std::scoped_lock lock(_selectiveAcksMutex);
        _takenAcks.swap(_selectiveAcks);
    }
    _newAcks = _takenAcks.size();
    if (_newAcks == 0) {
        // They are no reason to send a packet.
        _takenAcks.swap(_repeatedAcks);
        _newAcks = _takenAcks.size();
        return {};
    }
    _takenAcks.insert(_takenAcks.end(), _repeatedAcks.begin(), _repeatedAcks.end());

    return _takenAcks;
}

[[nodiscard]] PacketNumber RecvQueue::GetLastAck() const
{
    return _beginFullRecievedAck - 1;
}

} // namespace FastTransport::Protocol
