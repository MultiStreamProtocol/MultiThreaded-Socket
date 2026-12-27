#pragma once

#include <atomic>
#include <span>
#include <utility>
#include <vector>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "IRecvQueue.hpp"
#include "LockedList.hpp"
#include "RecvQueueStatus.hpp"
#include "SpinLock.hpp"

namespace FastTransport::Protocol {

using FastTransport::Containers::LockedList;

class RecvQueue final : public IRecvQueue {
public:
    RecvQueue();

    [[nodiscard]] std::pair<RecvQueueStatus, IPacket::Ptr> AddPacket(IPacket::Ptr&& packet) override;
    void ProccessUnorderedPackets() override;
    void AddCredit(std::size_t packets) override;
    [[nodiscard]] IPacket::List Reset() override;
    [[nodiscard]] bool NeedsWindowUpdate() const override;
    [[nodiscard]] SeqNumberType AnnounceWindow() override;
    LockedList<IPacket::Ptr>& GetUserData() override;

    [[nodiscard]] std::span<const SeqNumberType> TakeSelectiveAcks() override;
    [[nodiscard]] SeqNumberType GetLastAck() const override;

private:
    static constexpr std::size_t QueueSize = 65536;
    // Not worth a packet of its own below this.
    static constexpr SeqNumberType MinWindowUpdate = 500;

    [[nodiscard]] SeqNumberType GetWindowEnd() const;

    std::vector<IPacket::Ptr> _queue;
    LockedList<IPacket::Ptr> _data;
    Thread::SpinLock _selectiveAcksMutex;
    std::vector<SeqNumberType> _selectiveAcks;
    // The two change places, so that both keep their memory.
    std::vector<SeqNumberType> _takenAcks;
    std::atomic<SeqNumberType> _beginFullRecievedAck { 1 };
    // Moves on by the packets the application gives (back). So the queue and the
    // application together never hold more than that, plus InitialWindow, which
    // is a small part of the FastTransportContext's own packets: enough are left
    // to receive acknowledgements, which the application may be waiting for.
    std::atomic<SeqNumberType> _creditEnd { 1 + InitialWindow };
    std::atomic<SeqNumberType> _announcedEnd { 1 + InitialWindow };
    std::atomic<bool> _refused { false };
    bool _outOfOrderLogged { false };
};

} // namespace FastTransport::Protocol
