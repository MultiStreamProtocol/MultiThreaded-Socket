#pragma once

#include <cstddef>
#include <cstdint>

namespace FastTransport::Protocol {

enum class PacketType : int16_t {
    None = 0,
    Syn = 1,
    Ack = 2,
    SynAck = 3,
    Data = 4,
    Sack = 8,
    Fin = 16,
    Close = 32,
};

using MagicNumber = int;
using ConnectionID = std::uint16_t;
// What a packet carries: the low 32 bits of a PacketNumber. Compare it only after
// FromWire (PacketNumber.hpp).
using SeqNumberType = std::uint32_t;
using PayloadType = std::byte;
using PayloadSizeType = std::uint16_t;

static constexpr SeqNumberType MaxAcksSize = 300;
// Packets a side may send before the other has announced its receive window (the
// sequence number of a Sack is the first number that may not be sent yet).
static constexpr SeqNumberType InitialWindow = 1000;
static constexpr std::size_t MaxPayloadSize = 1300;

static constexpr size_t HeaderSize = sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID) + sizeof(ConnectionID) + sizeof(SeqNumberType) + sizeof(SeqNumberType) + sizeof(PayloadSizeType);
} // namespace FastTransport::Protocol
