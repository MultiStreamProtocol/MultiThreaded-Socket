#pragma once

#include <cstddef>
#include <optional>
#include <string_view>

#include "HeaderTypes.hpp"

namespace FastTransport::Protocol {

// How much data a packet carries. Both sides of a connection must use the same size,
// and it is chosen at start, because packets are created only then.
//
// The default passes everywhere, also through a link with an MTU of 1500 bytes.
static constexpr std::size_t DefaultPayloadSize = 1300;
// Fits an MTU of 9000 bytes with the headers.
static constexpr std::size_t LargestPayloadSize = 8872;

// Of the memory, and of files for a direct write.
static constexpr std::size_t PageSize = 4096;

// Such a payload begins at a page (UDPQueue::CreateBuffers): a disk can take whole pages
// from the packet itself.
[[nodiscard]] constexpr bool HoldsWholePages(std::size_t payloadSize) { return payloadSize != 0 && payloadSize % PageSize == 0; }

// Of a packet with a full payload: the largest datagram.
[[nodiscard]] constexpr int GetPacketSize(std::size_t payloadSize) { return static_cast<int>(payloadSize + HeaderSize); }

// Of a payload of `payloadSize` bytes: as many packets as hold the data of `packets`
// of the default size.
[[nodiscard]] constexpr std::size_t ScalePackets(std::size_t packets, std::size_t payloadSize)
{
    return ((packets * DefaultPayloadSize) + payloadSize - 1) / payloadSize;
}

[[nodiscard]] constexpr std::size_t CountPackets(std::size_t bytes, std::size_t payloadSize)
{
    return (bytes + payloadSize - 1) / payloadSize;
}

// Bytes, or with K at the end KiB: 1300, 8K. Nothing if it is not a size a packet may have.
[[nodiscard]] std::optional<std::size_t> ParsePayloadSize(std::string_view text);

} // namespace FastTransport::Protocol
