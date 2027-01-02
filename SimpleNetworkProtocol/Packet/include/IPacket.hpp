#pragma once

#include <cstddef>
#include <memory> // IWYU pragma: export
#include <span>
#include <utility>

#include "HeaderTypes.hpp"
#include "MultiList.hpp" // IWYU pragma: export

namespace FastTransport::Protocol {
class ConnectionAddr;
} // namespace FastTransport::Protocol

namespace FastTransport::Protocol {
class SharedPackets;

class IPacket {

public:
    using Ptr = std::unique_ptr<IPacket>;
    using List = Containers::MultiList<Ptr>;

    using ElementType = std::byte;

    IPacket() = default;
    IPacket(const IPacket& that) = default;
    IPacket(IPacket&& that) noexcept = default;
    IPacket& operator=(const IPacket& /*that*/) = default;
    IPacket& operator=(IPacket&& that) noexcept = default;
    virtual ~IPacket() = default;

    [[nodiscard]] virtual std::span<SeqNumberType> GetAcks() = 0;
    virtual void SetAcks(std::span<const SeqNumberType> acks) = 0;
    [[nodiscard]] virtual PacketType GetPacketType() const = 0;
    virtual void SetPacketType(PacketType type) = 0;
    [[nodiscard]] virtual ConnectionID GetSrcConnectionID() const = 0;
    virtual void SetSrcConnectionID(ConnectionID connectionId) = 0;
    [[nodiscard]] virtual ConnectionID GetDstConnectionID() const = 0;
    virtual void SetDstConnectionID(ConnectionID connectionId) = 0;
    [[nodiscard]] virtual SeqNumberType GetSeqNumber() const = 0;
    virtual void SetSeqNumber(SeqNumberType seq) = 0;
    [[nodiscard]] virtual SeqNumberType GetAckNumber() const = 0;
    virtual void SetAckNumber(SeqNumberType ack) = 0;
    // Of a data packet, which acknowledges nothing: its place in its message, from 1, if
    // the message may be given to the application before those sent earlier
    // (IConnection::Recv), otherwise 0.
    [[nodiscard]] SeqNumberType GetMessagePlace() const { return GetAckNumber(); }
    void SetMessagePlace(SeqNumberType place) { SetAckNumber(place); }
    virtual void SetMagic() = 0;
    // How many bytes of the buffer the last datagram filled: IsValid looks at no
    // more than these. What follows them is left from an earlier packet.
    virtual void SetReceivedSize(std::size_t size) = 0;
    [[nodiscard]] virtual bool IsValid() const = 0;

    [[nodiscard]] virtual const ConnectionAddr& GetDstAddr() const = 0;
    virtual void SetAddr(const ConnectionAddr& addr) = 0;

    virtual std::span<ElementType> GetPayload() = 0;
    virtual void SetPayload(std::span<const ElementType> payload) = 0;
    virtual void SetPayloadSize(std::size_t size) = 0;
    // The same with its capacity, for a free packet. It does not touch the memory of the packet, which
    // may take none yet (PacketMemory).
    virtual void SetWholePayload() = 0;
    // For a free packet that is not needed for now: what it holds is lost, and the system may have its
    // memory until ClaimMemory. Nobody may use it in between.
    virtual void ReleaseMemory() = 0;
    virtual void ClaimMemory() = 0;
    // The most it can carry. All packets of a connection have the same.
    [[nodiscard]] virtual std::size_t GetCapacity() const = 0;

    // The header and all the room for the payload. They need not lie next to each other.
    virtual std::span<ElementType> GetHeader() = 0;
    virtual std::span<ElementType> GetPayloadBuffer() = 0;
    // Copies what arrived: header and payload in a row.
    virtual void SetDatagram(std::span<const ElementType> datagram) = 0;

    // Others need its data too: it goes back to them, not to the free ones
    // (SendPool::GiveBack). `index` is its place in the message.
    void SetShared(std::shared_ptr<SharedPackets> shared, std::size_t index) noexcept
    {
        _shared = std::move(shared);
        _sharedIndex = index;
    }
    [[nodiscard]] bool IsShared() const noexcept { return _shared != nullptr; }
    [[nodiscard]] std::pair<std::shared_ptr<SharedPackets>, std::size_t> TakeShared() noexcept { return { std::move(_shared), _sharedIndex }; }

private:
    std::shared_ptr<SharedPackets> _shared;
    std::size_t _sharedIndex = 0;
};
} // namespace FastTransport::Protocol
