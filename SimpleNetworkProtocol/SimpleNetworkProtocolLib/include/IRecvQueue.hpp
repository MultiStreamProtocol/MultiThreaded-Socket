#pragma once

#include <cstddef>
#include <span>
#include <utility>

#include "IPacket.hpp"
#include "PacketNumber.hpp"
#include "RecvQueueStatus.hpp"

namespace FastTransport::Containers {
template <class T>
class LockedList;
} // namespace FastTransport::Containers

namespace FastTransport::Protocol {

using FastTransport::Containers::LockedList;

class IRecvQueue {
public:
    IRecvQueue() = default;
    IRecvQueue(const IRecvQueue&) = default;
    IRecvQueue(IRecvQueue&&) = default;
    IRecvQueue& operator=(const IRecvQueue&) = default;
    IRecvQueue& operator=(IRecvQueue&&) = default;
    virtual ~IRecvQueue() = default;

    [[nodiscard]] virtual std::pair<RecvQueueStatus, IPacket::Ptr> AddPacket(IPacket::Ptr&& packet) = 0;
    // Hands over what has its turn, and the messages that need not wait for it
    // (IConnection::Recv).
    virtual void ProccessUnorderedPackets() = 0;
    // The application gave this many packets to the connection, or gave them
    // back: that many more may be received ahead of it. Any thread.
    virtual void AddCredit(std::size_t packets) = 0;

    // Begins a new stream of packets (receiver, while nothing is sent).
    // Returns those that arrived out of order. The credit the application gave
    // and has not used stays.
    [[nodiscard]] virtual IPacket::List Reset() = 0;
    // The other side should hear of the window though there is nothing to acknowledge.
    [[nodiscard]] virtual bool NeedsWindowUpdate() const = 0;
    // The first sequence number that is refused, to send to the other side.
    [[nodiscard]] virtual PacketNumber AnnounceWindow() = 0;
    virtual LockedList<IPacket::Ptr>& GetUserData() = 0;

    // What to acknowledge since the last call. Valid until the next one. Send thread.
    [[nodiscard]] virtual std::span<const PacketNumber> TakeSelectiveAcks() = 0;
    [[nodiscard]] virtual PacketNumber GetLastAck() const = 0;
    // How many packets wait for one before them. Any thread.
    [[nodiscard]] virtual std::size_t CountOutOfOrder() const = 0;
};

} // namespace FastTransport::Protocol
