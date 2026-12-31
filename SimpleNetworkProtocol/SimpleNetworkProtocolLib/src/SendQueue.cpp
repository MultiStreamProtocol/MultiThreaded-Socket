#include "SendQueue.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <utility>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "MessageWriter.hpp"
#include "OutgoingPacket.hpp"
#include "PacketNumber.hpp"

namespace FastTransport::Protocol {

namespace {
    bool IsForAnyOrder(IPacket& first)
    {
        return first.GetPayload().size() >= MessageWriter::HeaderSize && (MessageWriter::ReadId(first) & MessageWriter::AnyOrderBit) != 0;
    }
} // namespace

SendQueue::SendQueue()
    : SendQueue(FirstPacketNumber)
{
}

SendQueue::SendQueue(PacketNumber first)
    : _lastPacketNumber(first - 1)
    , _windowEnd(first + InitialWindow)
{
}

void SendQueue::SendPackets(IPacket::List&& packets, bool needAck) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    if (needAck) {
        if (!packets.empty()) {
            _messages.push_back(std::move(packets));
        }
        return;
    }
    for (auto&& packet : packets) {
        packet->SetMagic();
        _serviceNeedToSend.push_back(OutgoingPacket(std::move(packet), needAck));
    }
}

void SendQueue::SendUrgentPackets(IPacket::List&& packets)
{
    if (!packets.empty()) {
        _urgentMessages.push_back(std::move(packets));
    }
}

void SendQueue::Hurry(std::span<const std::uint64_t> messages)
{
    if (messages.empty()) {
        return;
    }
    const auto begin = _messages.begin() + (_messageBegun ? 1 : 0);
    const auto rest = std::stable_partition(begin, _messages.end(), [&](IPacket::List& message) { // NOLINT(boost-use-ranges, modernize-use-ranges): returns the middle
        return !std::ranges::contains(messages, MessageWriter::ReadId(*message.front()) & ~MessageWriter::FlagBits);
    });
    for (auto message = rest; message != _messages.end(); ++message) {
        auto& first = *message->front();
        MessageWriter::WriteId(first, MessageWriter::ReadId(first) | MessageWriter::HurriedBit);
        _urgentMessages.push_back(std::move(*message));
    }
    _messages.erase(rest, _messages.end());
}

void SendQueue::ReSendPackets(OutgoingPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    for (auto& packet : packets) {
        _resendPackets.push_back(std::move(packet));
        std::ranges::push_heap(_resendPackets, OutgoingComparator {});
    }
}

OutgoingPacket::List SendQueue::GetPacketsToSend(size_t size)
{
    OutgoingPacket::List result;

    while (!_resendPackets.empty() && size > 0) {
        std::ranges::pop_heap(_resendPackets, OutgoingComparator {});
        result.push_back(std::move(_resendPackets.back()));
        _resendPackets.pop_back();
        size--;
    }

    size = std::min(size, GetAllowedPackets());
    while (size > 0 && !(_messages.empty() && _urgentMessages.empty())) {
        const bool urgent = !_messageBegun && !_urgentMessages.empty();
        auto& messages = urgent ? _urgentMessages : _messages;
        if (!_messageBegun && !_urgentBegun) {
            _nextPlace = IsForAnyOrder(*messages.front().front()) ? 1 : 0;
        }
        IPacket::List packets = messages.front().TryGenerate(size);
        const bool finished = messages.front().empty();
        if (finished) {
            messages.pop_front();
        }
        (urgent ? _urgentBegun : _messageBegun) = !finished;
        size -= packets.size();
        for (auto& packet : packets) {
            packet->SetMagic();
            packet->SetSeqNumber(ToWire(++_lastPacketNumber));
            packet->SetMessagePlace(_nextPlace);
            if (_nextPlace != 0) {
                ++_nextPlace;
            }
            result.push_back(OutgoingPacket(std::move(packet), true));
        }
    }

    return result;
}

std::size_t SendQueue::GetAllowedPackets()
{
    if (_messages.empty() && _urgentMessages.empty()) {
        _blockedSince.reset();
        return 0;
    }
    const PacketNumber next = _lastPacketNumber + 1;
    const PacketNumber end = _windowEnd;
    if (next < end) {
        _blockedSince.reset();
        return end - next;
    }
    // The announcement that opens the window may get lost. One packet past the
    // window is sent, and repeated as a lost one, until it is accepted: each
    // time the other side answers with its window.
    const auto now = clock::now();
    if (!_blockedSince) {
        _blockedSince = now;
    }
    return next == end && now - *_blockedSince >= ProbeDelay ? 1 : 0;
}

void SendQueue::SetWindowEnd(SeqNumberType end)
{
    // Announcements may arrive in another order; the window never shrinks.
    PacketNumber current = _windowEnd;
    const PacketNumber announced = FromWire(end, current);
    while (current < announced && !_windowEnd.compare_exchange_weak(current, announced)) {
    }
}

IPacket::List SendQueue::Reset(IPacket::List& service)
{
    IPacket::List data;
    for (auto& packet : _resendPackets) {
        data.push_back(std::move(packet.GetPacket()));
    }
    _resendPackets.clear();
    for (auto* const messages : { &_messages, &_urgentMessages }) {
        for (auto& message : *messages) {
            data.splice(std::move(message));
        }
        messages->clear();
    }
    _messageBegun = false;
    _urgentBegun = false;
    OutgoingPacket::List servicePackets;
    servicePackets.swap(_serviceNeedToSend);
    for (auto& packet : servicePackets) {
        service.push_back(std::move(packet.GetPacket()));
    }
    _lastPacketNumber = FirstPacketNumber - 1;
    _windowEnd = FirstPacketNumber + InitialWindow;
    _blockedSince.reset();
    return data;
}

OutgoingPacket::List SendQueue::GetServicePacketsToSend()
{
    OutgoingPacket::List result;
    result.splice(_serviceNeedToSend.TryGenerate(std::numeric_limits<size_t>::max()));
    return result;
}

bool SendQueue::OutgoingComparator::operator()(const OutgoingPacket& left, const OutgoingPacket& right) const // NOLINT(fuchsia-overloaded-operator)
{
    // Reversed for min-heap: smallest seq number at the top. This is an order: all
    // of them were sent within about one window.
    return IsLater(left.GetPacket()->GetSeqNumber(), right.GetPacket()->GetSeqNumber());
}
} // namespace FastTransport::Protocol
