#pragma once

#include <cstddef>
#include <cstdlib>
#include <optional>
#include <stdexcept>
#include <vector>

#include "IPacket.hpp"
#include "PayloadSize.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Test {

// How much a packet carries in the tests: SNP_TEST_PACKET_SIZE (as --packet-size), or
// the default. CI uses the default, but the tests must pass with 8K too.
inline std::size_t PayloadSize()
{
    static const std::size_t Size = [] {
        const char* const text = std::getenv("SNP_TEST_PACKET_SIZE"); // NOLINT(concurrency-mt-unsafe): nothing changes it
        const auto size = text == nullptr ? std::optional(Protocol::DefaultPayloadSize) : Protocol::ParsePayloadSize(text);
        if (!size) {
            throw std::invalid_argument("bad SNP_TEST_PACKET_SIZE");
        }
        return *size;
    }();
    return Size;
}

// Of a datagram.
inline int WireSize() { return Protocol::GetPacketSize(PayloadSize()); }

inline Protocol::IPacket::List CreateBuffers(std::size_t count) { return Protocol::UDPQueue::CreateBuffers(count, PayloadSize()); }

// As they are sent.
inline std::vector<std::byte> GetBytes(Protocol::IPacket& packet)
{
    std::vector<std::byte> bytes;
    bytes.append_range(packet.GetHeader());
    bytes.append_range(packet.GetPayload());
    return bytes;
}

} // namespace FastTransport::Test
