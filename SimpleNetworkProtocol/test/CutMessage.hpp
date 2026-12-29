#pragma once

#include <cstddef>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "TestPacketSize.hpp"

namespace FastTransport::Test {

// The first `size` bytes of a message, its header included. All its packets but
// the last one are full.
inline Protocol::IPacket::List CutMessage(Protocol::IPacket::List&& packets, std::size_t size) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    const std::size_t count = (size + FastTransport::Test::PayloadSize() - 1) / FastTransport::Test::PayloadSize();
    auto message = packets.TryGenerate(count);
    message.back()->SetPayloadSize(size - ((count - 1) * FastTransport::Test::PayloadSize()));
    return message;
}

} // namespace FastTransport::Test
