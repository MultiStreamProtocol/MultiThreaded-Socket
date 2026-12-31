#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "HeaderTypes.hpp"
#include "IConnection.hpp"
#include "IInFlightQueue.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"

namespace FastTransport::Protocol {

class IRecvQueue;
class ConnectionKey;

class IConnectionInternal : public IConnection {
public:
    virtual void SetConnected(bool connected) = 0;

    // One message.
    virtual void SendDataPackets(IPacket::List&& packets) = 0;
    virtual void SendUrgentDataPackets(IPacket::List&& packets, const std::vector<std::uint64_t>& needed) = 0;
    virtual void SendServicePackets(IPacket::List&& packets) = 0;

    [[nodiscard]] virtual IPacket::Ptr RecvPacket(IPacket::Ptr&& packet) = 0;
    // A packet arrived that the connection cannot use in its state.
    virtual void CountDroppedPacket() = 0;

    [[nodiscard]] virtual IPacket::List ProcessAcks() = 0;
    [[nodiscard]] virtual IInFlightQueue::Repeated CheckTimeouts() = 0;
    virtual void ReSendPackets(IInFlightQueue::Repeated&& packets) = 0;
    virtual void AddAcks(std::span<SeqNumberType> acks) = 0;
    virtual void SetLastAck(SeqNumberType acks) = 0;
    virtual void SetSendWindowEnd(SeqNumberType end) = 0;

    virtual IRecvQueue& GetRecvQueue() = 0;
    // The messages given by the user since the last call. Their packets are ready to
    // be sent, but for the numbers.
    struct UserData {
        // NOLINTBEGIN(misc-non-private-member-variables-in-classes): plain data
        struct Message {
            IPacket::List packets;
            // What their headers say.
            ConnectionID destination = 0;
        } __attribute__((aligned(64)));
        std::vector<Message> messages;
        struct Urgent {
            Message message;
            // IConnection::SendHurrying
            std::vector<std::uint64_t> needed;
        } __attribute__((aligned(128)));
        std::vector<Urgent> urgent;
        // NOLINTEND(misc-non-private-member-variables-in-classes)

        [[nodiscard]] bool Empty() const noexcept { return messages.empty() && urgent.empty(); }
    } __attribute__((aligned(64)));
    virtual UserData GetSendUserData() = 0;

    virtual void SetDestinationID(ConnectionID destinationId) = 0;
    [[nodiscard]] virtual ConnectionID GetDestinationID() const = 0;
    [[nodiscard]] virtual std::uint32_t GetInstance() const = 0;

    // What SYN or SYN-ACK carries: nothing if the programs have no keys.
    [[nodiscard]] virtual std::vector<std::byte> GetHandshakeMessage() = 0;
    // The SYN-ACK with `answer` came from the connection `peer`. Returns false if it is
    // not from somebody who has the key. Without keys any answer will do.
    [[nodiscard]] virtual bool FinishHandshake(ConnectionID peer, std::span<const std::byte> answer) = 0;
    // Only a SYN-ACK connects then.
    [[nodiscard]] virtual bool HasKeys() const = 0;

    [[nodiscard]] virtual const ConnectionKey& GetConnectionKey() const = 0;

    virtual IPacket::Ptr GetFreeSendPacket() = 0;
    virtual void AddFreeUserSendPackets(IPacket::List&& freePackets) = 0;
    virtual void NotifySendPacketsEvent() const = 0;
    // Nothing was sent for KeepAliveInterval: the other side cannot tell
    // whether this one is still there. Send thread.
    [[nodiscard]] virtual bool NeedsKeepAlive() const = 0;
};
} // namespace FastTransport::Protocol
