#pragma once

#include <atomic>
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

    [[nodiscard]] std::vector<PacketNumber> GetSelectiveAcks() override;
    [[nodiscard]] PacketNumber GetLastAck() const override;

private:
    static constexpr std::size_t QueueSize = 65536;
    // Not worth a packet of its own below this.
    static constexpr PacketNumber MinWindowUpdate = 500;

    [[nodiscard]] PacketNumber GetWindowEnd() const;

    std::vector<IPacket::Ptr> _queue;
    LockedList<IPacket::Ptr> _data;
    Thread::SpinLock _selectiveAcksMutex;
    std::vector<PacketNumber> _selectiveAcks;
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
