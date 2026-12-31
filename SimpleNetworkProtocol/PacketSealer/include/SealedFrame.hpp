#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>

#include "FrameCipher.hpp"
#include "PacketStream.hpp"

namespace FastTransport::Protocol {

// Where sealed data belongs. It is not sent with the data, but opening it as another
// one fails. So nobody can put parts of messages together anew.
struct MessageContext {
    std::uint64_t messageId = 0;
    // A message may be sealed in parts, each by a call of its own: such as its fields,
    // which are needed first, and its data.
    std::uint32_t part = 0;
} __attribute__((aligned(16)));

enum class Codec : std::uint8_t {
    None = 0,
    Lz4 = 1,
};

// What stands before the data of a frame. The tag follows the data.
struct FrameHeader {
    static constexpr std::size_t Size = 16;
    // Of the header and the tag.
    static constexpr std::size_t Overhead = Size + FrameCipher::TagSize;
    // Of the data in a frame before it is compressed. With the buffers to compress it
    // that fits into the L2 cache of a core.
    static constexpr std::size_t MaxPlainSize = std::size_t { 32 } * 1024;

    using Bytes = std::array<std::byte, Size>;
    // The header, the context, and the place of the frame in the part.
    using Authenticated = std::array<std::byte, 2 * Size>;

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    std::uint64_t number = 0;
    std::uint32_t storedSize = 0;
    std::uint32_t plainSize = 0;
    Codec codec = Codec::None;
    // A packet that was not full ends with this frame (Sealer::Seal).
    bool endsPacket = false;
    // NOLINTEND(misc-non-private-member-variables-in-classes)

    [[nodiscard]] Bytes ToBytes() const;
    // Nothing if the frame is cut, or no one could have made it.
    [[nodiscard]] static std::optional<FrameHeader> Read(PartsReader& reader);
    [[nodiscard]] Authenticated Authenticate(const MessageContext& context, std::uint32_t index, bool isLast) const;
} __attribute__((aligned(32)));

} // namespace FastTransport::Protocol
