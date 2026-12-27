#include "Packet.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <span>
#include <vector>

#include "HeaderBuffer.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"

namespace FastTransport::Protocol {

Packet::Packet(int size)
    : _element(size)
    , _receivedSize(_element.size())
    , _time(0)
{
    _created.fetch_add(1, std::memory_order_relaxed);
}

Packet::~Packet()
{
    _destroyed.fetch_add(1, std::memory_order_relaxed);
}

std::span<SeqNumberType> Packet::GetAcks()
{
    return Acks(_element.data(), _element.size()).GetAcks();
}

void Packet::SetAcks(std::span<const SeqNumberType> acks)
{
    Acks(_element.data(), _element.size()).SetAcks(acks);
}

PacketType Packet::GetPacketType() const
{
    return Header(_element.data(), _element.size()).GetPacketType();
}

void Packet::SetPacketType(PacketType type)
{
    Header(_element.data(), _element.size()).SetPacketType(type);
}

[[nodiscard]] ConnectionID Packet::GetSrcConnectionID() const
{
    return Header(_element.data(), _element.size()).GetSrcConnectionID();
}

void Packet::SetSrcConnectionID(ConnectionID connectionId)
{
    Header(_element.data(), _element.size()).SetSrcConnectionID(connectionId);
}

[[nodiscard]] ConnectionID Packet::GetDstConnectionID() const
{
    return Header(_element.data(), _element.size()).GetDstConnectionID();
}

void Packet::SetDstConnectionID(ConnectionID connectionId)
{
    Header(_element.data(), _element.size()).SetDstConnectionID(connectionId);
}

[[nodiscard]] SeqNumberType Packet::GetSeqNumber() const
{
    return Header(_element.data(), _element.size()).GetSeqNumber();
}

void Packet::SetSeqNumber(SeqNumberType seq)
{
    Header(_element.data(), _element.size()).SetSeqNumber(seq);
}

[[nodiscard]] SeqNumberType Packet::GetAckNumber() const
{
    return Header(_element.data(), _element.size()).GetAckNumber();
}

void Packet::SetAckNumber(SeqNumberType ack)
{
    Header(_element.data(), _element.size()).SetAckNumber(ack);
}

void Packet::SetMagic()
{
    Header(_element.data(), _element.size()).SetMagic();
}

void Packet::SetReceivedSize(std::size_t size)
{
    _receivedSize = size;
}

bool Packet::IsValid() const
{
    return Header(_element.data(), std::min(_receivedSize, _element.size())).IsValid();
}

std::span<IPacket::ElementType> Packet::GetPayload()
{
    return Payload(_element.data(), _element.size()).GetPayload();
}

void Packet::SetPayload(std::span<const IPacket::ElementType> payload)
{
    Payload(_element.data(), _element.size()).SetPayload(payload);
}

void Packet::SetPayloadSize(std::size_t size)
{
    Payload(_element.data(), _element.size()).SetPayloadSize(size);
}

std::span<IPacket::ElementType> Packet::GetBuffer()
{
    const PayloadSizeType payloadSize = Header(_element.data(), _element.size()).GetPayloadSize();
    return { _element.data(), HeaderSize + payloadSize };
}

} // namespace FastTransport::Protocol
