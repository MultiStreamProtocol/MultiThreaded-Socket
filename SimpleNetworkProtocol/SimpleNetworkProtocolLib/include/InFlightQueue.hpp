#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "HeaderTypes.hpp"
#include "IInFlightQueue.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "PacketNumber.hpp"
#include "SpeedController.hpp"
#include "SpinLock.hpp"

namespace FastTransport::Protocol {

class ConnectionContext;

// The packets that were sent and not acknowledged yet. The acks come on the receive
// thread (SetLastAck, AddAcks); the rest is for the send thread only.
class InFlightQueue final : public IInFlightQueue {
public:
    // With at most that many on their way, and no more to send, each packet goes twice
    // (SpeedController::CheckCopy). As many as a read of 32 KB takes.
    static constexpr std::size_t FewPackets = 32;
    // Those with at most that many bytes go twice however many are on their way: many
    // requests at once are little traffic, but a lost one holds up all after it.
    static constexpr std::size_t SmallPayload = 256;

    explicit InFlightQueue(const std::shared_ptr<ConnectionContext>& context);
    // `first` is the number of the first packet.
    InFlightQueue(const std::shared_ptr<ConnectionContext>& context, PacketNumber first);
    [[nodiscard]] std::pair<IPacket::List, IPacket::List> AddQueue(OutgoingPacket::List&& packets) override;
    void SetLastAck(SeqNumberType lastAck) override;
    void AddAcks(std::span<SeqNumberType> acks) override;
    [[nodiscard]] IPacket::List ProcessAcks() override;
    [[nodiscard]] Repeated CheckTimeouts() override;
    [[nodiscard]] size_t GetNumberPacketToSend() override;
    void OnSend(OutgoingPacket::List& packets) override;
    [[nodiscard]] bool WaitsForTime() const override { return _speedController.WaitsForTime(); }
    [[nodiscard]] IPacket::List GetAllPackets() override;
    [[nodiscard]] const SpeedController& GetSpeedController() const override { return _speedController; }

private:
    using clock = std::chrono::steady_clock;

    // A place for each number from _begin to _end, in a ring: without a packet if that
    // was acknowledged, waits to be sent again, or has not come back from the UDPQueue.
    struct Places {
        std::vector<OutgoingPacket> packets;
        // The ack was here before the packet came back.
        std::vector<char> acked;
    } __attribute__((aligned(64)));
    static constexpr std::size_t MinPlaces = 1024; // a power of two, as all sizes

    [[nodiscard]] std::size_t GetPlace(PacketNumber number) const noexcept { return number & (_places.packets.size() - 1); }
    // The place is empty then.
    [[nodiscard]] IPacket::Ptr Acknowledge(OutgoingPacket& packet, clock::time_point now);
    void GrowUpTo(PacketNumber end);

    Thread::SpinLock _receivedAcksMutex;
    // As they came: ProcessAcks rebuilds the numbers, _begin is of its thread.
    std::vector<SeqNumberType> _receivedAcks;
    // Its memory is used again.
    std::vector<SeqNumberType> _acks;
    SpeedController _speedController;

    Places _places;
    // All before it are acknowledged.
    PacketNumber _begin;
    // After the last one sent.
    PacketNumber _end;
    std::size_t _count = 0;

    std::atomic<PacketNumber> _lastAckNumber;
};
} // namespace FastTransport::Protocol
