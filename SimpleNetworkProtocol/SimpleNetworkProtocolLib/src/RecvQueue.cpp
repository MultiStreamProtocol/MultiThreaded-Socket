#include "RecvQueue.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <utility>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "RecvQueueStatus.hpp"

namespace FastTransport::Protocol {

RecvQueue::RecvQueue()
    : _queue(QueueSize)
{
}

std::pair<RecvQueueStatus, IPacket::Ptr> RecvQueue::AddPacket(IPacket::Ptr&& packet)
{
    ZoneScopedN("RecvQueue::AddPacket");
    const SeqNumberType packetNumber = packet->GetSeqNumber();

    if (packetNumber == ~SeqNumberType {}) {
        throw std::runtime_error("Wrong packet number");
    }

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
        assert(_beginFullRecievedAck != (std::numeric_limits<SeqNumberType>::max)());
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
    _creditEnd += static_cast<SeqNumberType>(packets);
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
    _creditEnd -= _beginFullRecievedAck - 1;
    _beginFullRecievedAck = 1;
    _announcedEnd = 1 + InitialWindow;
    _refused = false;
    _outOfOrderLogged = false;
    return packets;
}

SeqNumberType RecvQueue::GetWindowEnd() const
{
    return std::min<SeqNumberType>(_creditEnd, _beginFullRecievedAck + static_cast<SeqNumberType>(QueueSize));
}

bool RecvQueue::NeedsWindowUpdate() const
{
    return _refused || GetWindowEnd() - _announcedEnd >= MinWindowUpdate;
}

SeqNumberType RecvQueue::AnnounceWindow()
{
    _refused = false;
    _announcedEnd = GetWindowEnd();
    return _announcedEnd;
}

LockedList<IPacket::Ptr>& RecvQueue::GetUserData()
{
    return _data;
}

std::vector<SeqNumberType> RecvQueue::GetSelectiveAcks()
{
    std::vector<SeqNumberType> selectiveAcks;

    {
        const std::scoped_lock lock(_selectiveAcksMutex);
        selectiveAcks.swap(_selectiveAcks);
    }

    return selectiveAcks;
}

[[nodiscard]] SeqNumberType RecvQueue::GetLastAck() const
{
    return _beginFullRecievedAck - 1;
}

} // namespace FastTransport::Protocol
