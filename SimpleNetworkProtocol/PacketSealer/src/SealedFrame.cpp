#include "SealedFrame.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>

#include "PacketStream.hpp"

namespace FastTransport::Protocol {

namespace {
    constexpr std::size_t StoredSizeOffset = sizeof(std::uint64_t);
    constexpr std::size_t PlainSizeOffset = StoredSizeOffset + sizeof(std::uint32_t);
    // The codec is in the upper byte of the last field, and the highest bit is endsPacket.
    constexpr unsigned CodecShift = 24;
    constexpr std::uint32_t EndsPacketBit = std::uint32_t { 1 } << 31U;
    constexpr std::uint32_t PlainSizeMask = (std::uint32_t { 1 } << CodecShift) - 1;
    static_assert(FrameHeader::MaxPlainSize <= PlainSizeMask);
    static_assert(PlainSizeOffset + sizeof(std::uint32_t) == FrameHeader::Size);
} // namespace

FrameHeader::Bytes FrameHeader::ToBytes() const
{
    const std::uint32_t sizeAndCodec = plainSize | (static_cast<std::uint32_t>(codec) << CodecShift) | (endsPacket ? EndsPacketBit : 0);
    Bytes bytes {};
    std::memcpy(bytes.data(), &number, sizeof(number));
    std::memcpy(&bytes[StoredSizeOffset], &storedSize, sizeof(storedSize));
    std::memcpy(&bytes[PlainSizeOffset], &sizeAndCodec, sizeof(sizeAndCodec));
    return bytes;
}

std::optional<FrameHeader> FrameHeader::Read(PartsReader& reader)
{
    Bytes bytes {};
    if (!reader.Read(bytes)) {
        return std::nullopt;
    }
    FrameHeader header;
    std::uint32_t sizeAndCodec = 0;
    std::memcpy(&header.number, bytes.data(), sizeof(header.number));
    std::memcpy(&header.storedSize, &bytes[StoredSizeOffset], sizeof(header.storedSize));
    std::memcpy(&sizeAndCodec, &bytes[PlainSizeOffset], sizeof(sizeAndCodec));
    header.plainSize = sizeAndCodec & PlainSizeMask;
    header.endsPacket = (sizeAndCodec & EndsPacketBit) != 0;
    const std::uint32_t codec = (sizeAndCodec & ~EndsPacketBit) >> CodecShift;
    header.codec = static_cast<Codec>(codec);

    const bool sizesFit = header.codec == Codec::None ? header.storedSize == header.plainSize : header.storedSize < header.plainSize;
    if (codec > static_cast<std::uint32_t>(Codec::Lz4) || !sizesFit || header.plainSize > MaxPlainSize
        || std::size_t { header.storedSize } + FrameCipher::TagSize > reader.GetLeft()) {
        return std::nullopt;
    }
    return header;
}

FrameHeader::Authenticated FrameHeader::Authenticate(const MessageContext& context, std::uint32_t index, bool isLast) const
{
    constexpr std::size_t PartOffset = Size + sizeof(context.messageId);
    constexpr std::size_t PlaceOffset = PartOffset + sizeof(context.part);
    static_assert(PlaceOffset + sizeof(index) == sizeof(Authenticated));
    const std::uint32_t place = (index << 1U) | (isLast ? 1U : 0U);
    Authenticated bytes {};
    std::ranges::copy(ToBytes(), bytes.begin());
    std::memcpy(&bytes[Size], &context.messageId, sizeof(context.messageId));
    std::memcpy(&bytes[PartOffset], &context.part, sizeof(context.part));
    std::memcpy(&bytes[PlaceOffset], &place, sizeof(place));
    return bytes;
}

} // namespace FastTransport::Protocol
