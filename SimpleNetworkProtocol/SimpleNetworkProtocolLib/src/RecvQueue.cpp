#include "RecvQueue.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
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
    , _arrived(QueueSize)
    , _taken(QueueSize)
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
    if (queuePacket || _taken[packetNumber % QueueSize]) {
        return { RecvQueueStatus::Duplicated, std::move(packet) };
    }

    queuePacket = std::move(packet);
    _added.push_back(packetNumber);
    _held.store(_held.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    return { RecvQueueStatus::New, nullptr };
}

void RecvQueue::ProccessUnorderedPackets()
{
    ZoneScopedN("RecvQueue::ProccessUnorderedPackets");
    IPacket::List data;
    while (true) {
        const std::size_t slot = _beginFullRecievedAck % QueueSize;
        if (auto& nextPacket = _queue[slot]; nextPacket) {
            if (const auto place = nextPacket->GetMessagePlace(); place != 0) {
                if (place == 1) {
                    _arrived[slot] = 0;
                }
                nextPacket->SetMessagePlace(0);
            }
            data.push_back(std::move(nextPacket));
        } else if (_taken[slot]) {
            _taken[slot] = false;
            --_takenCount;
        } else {
            break;
        }
        _beginFullRecievedAck++;
    }

    if (_held.load(std::memory_order_relaxed) == data.size()) {
        // Nothing waits, as nearly always without loss.
        _added.clear();
    } else if (auto ahead = TakeWholeMessages(); !ahead.empty()) {
        _held.store(_held.load(std::memory_order_relaxed) - ahead.size(), std::memory_order_relaxed);
        // In front, so that nobody has to look for them.
        _data.LockedSpliceFront(std::move(ahead));
        _data.NotifyAll();
    }
    if (!data.empty()) {
        _held.store(_held.load(std::memory_order_relaxed) - data.size(), std::memory_order_relaxed);
        _data.LockedSplice(std::move(data));
        _data.NotifyAll();
    }
}

void RecvQueue::NoteArrived(PacketNumber number)
{
    const PacketNumber place = _queue[number % QueueSize]->GetMessagePlace();
    // If its message has begun to go to the application, the rest goes in order too.
    if (place == 0 || number - _beginFullRecievedAck < place - 1) {
        return;
    }
    const PacketNumber first = number - (place - 1);
    const std::uint32_t arrived = ++_arrived[first % QueueSize];
    const auto& begin = _queue[first % QueueSize];
    if (!begin || begin->GetPayload().size() < sizeof(std::uint32_t)) {
        return;
    }
    // MessageWriter: the message begins with the number of its packets.
    std::uint32_t count = 0;
    std::memcpy(&count, begin->GetPayload().data(), sizeof(count));
    if (arrived == count) {
        _whole.push_back(first);
    }
}

bool RecvQueue::IsWhole(PacketNumber first, std::uint32_t count) const
{
    for (std::uint32_t place = 1; place <= count; ++place) {
        const auto& packet = _queue[(first + place - 1) % QueueSize];
        if (!packet || packet->GetMessagePlace() != place) {
            return false;
        }
    }
    return true;
}

IPacket::List RecvQueue::TakeWholeMessages()
{
    for (const PacketNumber number : _added) {
        if (number >= _beginFullRecievedAck) {
            NoteArrived(number);
        }
    }
    _added.clear();

    IPacket::List data;
    for (const PacketNumber first : _whole) {
        const std::uint32_t count = _arrived[first % QueueSize];
        // The other side may have sent wrong places.
        if (!IsWhole(first, count)) {
            continue;
        }
        _arrived[first % QueueSize] = 0;
        for (PacketNumber number = first; number < first + count; ++number) {
            data.push_back(std::move(_queue[number % QueueSize]));
            _taken[number % QueueSize] = true;
        }
        _takenCount += count;
    }
    _whole.clear();
    return data;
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
    // Everything before _beginFullRecievedAck went to the application, and what was taken.
    _creditEnd -= _beginFullRecievedAck - FirstPacketNumber + _takenCount;
    std::ranges::fill(_arrived, 0);
    _added.clear();
    _whole.clear();
    _taken.assign(QueueSize, false);
    _takenCount = 0;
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
