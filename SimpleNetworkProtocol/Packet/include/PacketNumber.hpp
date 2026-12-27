#pragma once

#include <cstdint>

#include "HeaderTypes.hpp"

namespace FastTransport::Protocol {

// The number of a packet in a session. It never overflows. The packet carries only
// its low 32 bits (SeqNumberType); the other side rebuilds the rest (FromWire).
using PacketNumber = std::uint64_t;

inline constexpr PacketNumber FirstPacketNumber = 1;

[[nodiscard]] constexpr SeqNumberType ToWire(PacketNumber number) noexcept
{
    return static_cast<SeqNumberType>(number);
}

// The number closest to `known` that has these low 32 bits. Right as long as the two
// are less than 2^31 packets apart; the window is far smaller.
[[nodiscard]] constexpr PacketNumber FromWire(SeqNumberType wire, PacketNumber known) noexcept
{
    constexpr PacketNumber WireRange = PacketNumber { 1 } << 32U;
    const SeqNumberType ahead = wire - ToWire(known); // modulo 2^32
    if (ahead < WireRange / 2) {
        return known + ahead;
    }
    const PacketNumber back = WireRange - ahead;
    // There is nothing before 0: then it is far ahead.
    return back <= known ? known - back : known + ahead;
}

// Whether `left` comes after `right`, for numbers less than 2^31 apart.
[[nodiscard]] constexpr bool IsLater(SeqNumberType left, SeqNumberType right) noexcept
{
    constexpr SeqNumberType HalfRange = SeqNumberType { 1 } << 31U;
    return left != right && left - right < HalfRange;
}

} // namespace FastTransport::Protocol
