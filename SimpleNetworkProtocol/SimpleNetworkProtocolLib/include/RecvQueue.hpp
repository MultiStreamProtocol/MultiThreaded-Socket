#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>
#include <vector>

#include "IPacket.hpp"
#include "IRecvQueue.hpp"
#include "LockedList.hpp"
#include "PacketNumber.hpp"
#include "RecvQueueStatus.hpp"
#include "SpinLock.hpp"

namespace FastTransport::Protocol {

using FastTransport::Containers::LockedList;

class RecvQueue final : public IRecvQueue {
public:
    RecvQueue();
    // `first` is the number of the first packet, until Reset.
    explicit RecvQueue(PacketNumber first);

    [[nodiscard]] std::pair<RecvQueueStatus, IPacket::Ptr> AddPacket(IPacket::Ptr&& packet) override;
    void ProccessUnorderedPackets() override;
    void AddCredit(std::size_t packets) override;
    [[nodiscard]] IPacket::List Reset() override;
    [[nodiscard]] bool NeedsWindowUpdate() const override;
    [[nodiscard]] PacketNumber AnnounceWindow() override;
    LockedList<IPacket::Ptr>& GetUserData() override;

    [[nodiscard]] std::span<const PacketNumber> TakeSelectiveAcks() override;
    [[nodiscard]] PacketNumber GetLastAck() const override;
    [[nodiscard]] std::size_t CountOutOfOrder() const override { return _held.load(std::memory_order_relaxed); }

private:
    static constexpr std::size_t QueueSize = 65536;
    // Not worth a packet of its own below this.
    static constexpr PacketNumber MinWindowUpdate = 500;

    [[nodiscard]] PacketNumber GetWindowEnd() const;
    // It is in the queue. If it may be handed over before its turn, it counts for its message.
    void NoteArrived(PacketNumber number);
    // Whether all packets of the message are in the queue that begins with this one.
    [[nodiscard]] bool IsWhole(PacketNumber first, std::uint32_t count) const;
    [[nodiscard]] IPacket::List TakeWholeMessages();

    std::vector<IPacket::Ptr> _queue;
    // Since the last ProccessUnorderedPackets.
    std::vector<PacketNumber> _added;
    // Of messages that may be handed over before their turn: how many packets have
    // arrived, in the slot of the first one. Counted only while something waits.
    std::vector<std::uint32_t> _arrived;
    // The first packets of those that are whole.
    std::vector<PacketNumber> _whole;
    // The slots of packets that were handed over before their turn.
    std::vector<bool> _taken;
    std::size_t _takenCount = 0;
    // How many are in it. Only the receive thread writes it.
    std::atomic<std::size_t> _held { 0 };
    LockedList<IPacket::Ptr> _data;
    Thread::SpinLock _selectiveAcksMutex;
    std::vector<PacketNumber> _selectiveAcks;
    // The two change places, so that both keep their memory.
    std::vector<PacketNumber> _takenAcks;
    // So many of them were not taken before; the others are repeated.
    std::size_t _newAcks = 0;
    std::vector<PacketNumber> _repeatedAcks;
    std::atomic<PacketNumber> _beginFullRecievedAck;
    // Moves on by the packets the application gives (back). So the queue and the
    // application together never hold more than that, plus InitialWindow, which
    // is a small part of the FastTransportContext's own packets: enough are left
    // to receive acknowledgements, which the application may be waiting for.
    std::atomic<PacketNumber> _creditEnd;
    std::atomic<PacketNumber> _announcedEnd;
    std::atomic<bool> _refused { false };
    bool _outOfOrderLogged { false };
};

} // namespace FastTransport::Protocol
