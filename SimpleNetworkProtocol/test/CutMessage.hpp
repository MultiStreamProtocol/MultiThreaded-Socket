#pragma once

#include <cstddef>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"

namespace FastTransport::Test {

// The first `size` bytes of a message, its header included. All its packets but
// the last one are full.
inline Protocol::IPacket::List CutMessage(Protocol::IPacket::List&& packets, std::size_t size) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    const std::size_t count = (size + Protocol::MaxPayloadSize - 1) / Protocol::MaxPayloadSize;
    auto message = packets.TryGenerate(count);
    message.back()->SetPayloadSize(size - ((count - 1) * Protocol::MaxPayloadSize));
    return message;
}

} // namespace FastTransport::Test
