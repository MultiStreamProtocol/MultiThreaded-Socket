#include "SendQueue.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <limits>
#include <utility>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"

namespace FastTransport::Protocol {

SendQueue::SendQueue()
    : _nextPacketNumber(0)
{
}

void SendQueue::SendPackets(IPacket::List&& packets, bool needAck) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    for (auto&& packet : packets) {
        packet->SetMagic();

        if (needAck) {
            packet->SetSeqNumber(++_nextPacketNumber);
            _needToSend.push_back(OutgoingPacket(std::move(packet), needAck));
        } else {
            _serviceNeedToSend.push_back(OutgoingPacket(std::move(packet), needAck));
        }
    }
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
    if (size != 0U) {
        result.splice(_needToSend.TryGenerate(size));
    }

    return result;
}

std::size_t SendQueue::GetAllowedPackets()
{
    if (_needToSend.empty()) {
        _blockedSince.reset();
        return 0;
    }
    const SeqNumberType next = _needToSend.front().GetPacket()->GetSeqNumber();
    const SeqNumberType end = _windowEnd;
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
    SeqNumberType current = _windowEnd;
    while (current < end && !_windowEnd.compare_exchange_weak(current, end)) {
    }
}

OutgoingPacket::List SendQueue::GetServicePacketsToSend()
{
    OutgoingPacket::List result;
    result.splice(_serviceNeedToSend.TryGenerate(std::numeric_limits<size_t>::max()));
    return result;
}

bool SendQueue::OutgoingComparator::operator()(const OutgoingPacket& left, const OutgoingPacket& right) const // NOLINT(fuchsia-overloaded-operator)
{
    // Reversed for min-heap: smallest seq number at the top
    return left.GetPacket()->GetSeqNumber() > right.GetPacket()->GetSeqNumber();
}
} // namespace FastTransport::Protocol
