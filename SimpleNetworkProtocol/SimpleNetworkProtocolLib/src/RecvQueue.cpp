#include "RecvQueue.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cstddef>
#include <mutex>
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

std::vector<PacketNumber> RecvQueue::GetSelectiveAcks()
{
    std::vector<PacketNumber> selectiveAcks;

    {
        const std::scoped_lock lock(_selectiveAcksMutex);
        selectiveAcks.swap(_selectiveAcks);
    }

    return selectiveAcks;
}

[[nodiscard]] PacketNumber RecvQueue::GetLastAck() const
{
    return _beginFullRecievedAck - 1;
}

} // namespace FastTransport::Protocol
