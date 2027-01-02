#include "Packet.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <span>
#include <utility>

#include "HeaderBuffer.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "PacketMemory.hpp"

namespace FastTransport::Protocol {

Packet::Packet(int size)
    : _inRow(size)
    , _header(_inRow.data())
    , _payload(std::span(_inRow).subspan(HeaderSize))
    , _receivedSize(GetSize())
{
    _created.fetch_add(1, std::memory_order_relaxed);
}

Packet::Packet(std::shared_ptr<PacketMemory> memory, std::size_t index)
    : _memory(std::move(memory))
    , _index(index)
    , _header(_memory->HasHeaders() ? _memory->Get(index).data() : _apart.data())
    , _payload(_memory->Get(index).subspan(_memory->HasHeaders() ? HeaderSize : 0))
    , _receivedSize(GetSize())
{
    _created.fetch_add(1, std::memory_order_relaxed);
}

Packet::~Packet()
{
    _destroyed.fetch_add(1, std::memory_order_relaxed);
}

std::span<SeqNumberType> Packet::GetAcks()
{
    return { reinterpret_cast<SeqNumberType*>(_payload.data()), GetPayload().size() / sizeof(SeqNumberType) }; // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

void Packet::SetAcks(std::span<const SeqNumberType> acks)
{
    SetPayload(std::as_bytes(acks));
}

PacketType Packet::GetPacketType() const
{
    return Header(_header, HeaderSize).GetPacketType();
}

void Packet::SetPacketType(PacketType type)
{
    Header(_header, HeaderSize).SetPacketType(type);
}

[[nodiscard]] ConnectionID Packet::GetSrcConnectionID() const
{
    return Header(_header, HeaderSize).GetSrcConnectionID();
}

void Packet::SetSrcConnectionID(ConnectionID connectionId)
{
    Header(_header, HeaderSize).SetSrcConnectionID(connectionId);
}

[[nodiscard]] ConnectionID Packet::GetDstConnectionID() const
{
    return Header(_header, HeaderSize).GetDstConnectionID();
}

void Packet::SetDstConnectionID(ConnectionID connectionId)
{
    Header(_header, HeaderSize).SetDstConnectionID(connectionId);
}

[[nodiscard]] SeqNumberType Packet::GetSeqNumber() const
{
    return Header(_header, HeaderSize).GetSeqNumber();
}

void Packet::SetSeqNumber(SeqNumberType seq)
{
    Header(_header, HeaderSize).SetSeqNumber(seq);
}

[[nodiscard]] SeqNumberType Packet::GetAckNumber() const
{
    return Header(_header, HeaderSize).GetAckNumber();
}

void Packet::SetAckNumber(SeqNumberType ack)
{
    Header(_header, HeaderSize).SetAckNumber(ack);
}

void Packet::SetMagic()
{
    Header(_header, HeaderSize).SetMagic();
}

void Packet::SetReceivedSize(std::size_t size)
{
    _receivedSize = size;
}

bool Packet::IsValid() const
{
    return Header(_header, std::min(_receivedSize, GetSize())).IsValid();
}

std::span<IPacket::ElementType> Packet::GetPayload()
{
    return _isWhole ? _payload : std::span(_payload.data(), Header(_header, HeaderSize).GetPayloadSize());
}

void Packet::SetPayload(std::span<const IPacket::ElementType> payload)
{
    SetPayloadSize(payload.size());
    std::ranges::copy(payload, _payload.begin());
}

void Packet::SetPayloadSize(std::size_t size)
{
    _isWhole = false;
    Header(_header, HeaderSize).SetPayloadSize(size);
}

std::span<IPacket::ElementType> Packet::GetHeader()
{
    if (_isWhole) {
        SetPayloadSize(_payload.size());
    }
    return { _header, HeaderSize };
}

void Packet::ReleaseMemory()
{
    SetWholePayload();
    if (_memory) {
        _memory->Release(_index);
    }
}

void Packet::ClaimMemory()
{
    if (_memory) {
        _memory->Claim(_index);
    }
}

void Packet::SetDatagram(std::span<const IPacket::ElementType> datagram)
{
    _isWhole = false;
    const auto taken = datagram.first(std::min(datagram.size(), GetSize()));
    const auto header = taken.first(std::min(taken.size(), HeaderSize));
    std::ranges::copy(header, _header);
    std::ranges::copy(taken.subspan(header.size()), _payload.begin());
    SetReceivedSize(datagram.size());
}

} // namespace FastTransport::Protocol
