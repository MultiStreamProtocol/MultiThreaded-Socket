#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <span>
#include <vector>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "ISendQueue.hpp"
#include "OutgoingPacket.hpp"
#include "PacketNumber.hpp"

namespace FastTransport::Protocol {

using FastTransport::Containers::MultiList;

class SendQueue final : public ISendQueue {
public:
    SendQueue();
    // `first` is the number of the first packet, until Reset.
    explicit SendQueue(PacketNumber first);

    void SendPackets(IPacket::List&& packets, bool needAck) override;
    void SendUrgentPackets(IPacket::List&& packets) override;
    void Hurry(std::span<const std::uint64_t> messages) override;
    void ReSendPackets(OutgoingPacket::List&& packets) override;

    // make list of list to get fast 1k packets
    [[nodiscard]] OutgoingPacket::List GetPacketsToSend(size_t size) override;
    [[nodiscard]] bool HasPacketsToSend() const override { return !_messages.empty() || !_urgentMessages.empty() || !_resendPackets.empty(); }
    [[nodiscard]] OutgoingPacket::List GetServicePacketsToSend() override;
    void SetWindowEnd(SeqNumberType end) override;
    [[nodiscard]] IPacket::List Reset(IPacket::List& service) override;

private:
    struct OutgoingComparator {
        bool operator()(const OutgoingPacket& left, const OutgoingPacket& right) const; // NOLINT(fuchsia-overloaded-operator)
    };
    std::vector<OutgoingPacket> _resendPackets;

    // Messages not sent yet. Their packets are numbered when they are sent, so
    // an urgent one can go ahead; the receiver knows only the order of the numbers.
    std::deque<IPacket::List> _messages;
    std::deque<IPacket::List> _urgentMessages;
    // Some packets of the first of _messages were sent: the rest comes next.
    bool _messageBegun = false;
    // The same of _urgentMessages.
    bool _urgentBegun = false;
    // IPacket::GetMessagePlace of the next packet of the message that is sent now.
    SeqNumberType _nextPlace = 0;
    MultiList<OutgoingPacket> _serviceNeedToSend;
    PacketNumber _lastPacketNumber;

    using clock = std::chrono::steady_clock;
    static constexpr auto ProbeDelay = std::chrono::milliseconds(100);
    // How many new packets fit into the window of the other side.
    [[nodiscard]] std::size_t GetAllowedPackets();
    std::atomic<PacketNumber> _windowEnd;
    std::optional<clock::time_point> _blockedSince;
};
} // namespace FastTransport::Protocol
