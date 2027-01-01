#include "Opener.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <lz4.h>
#include <optional>
#include <span>
#include <utility>

#include "FrameCipher.hpp"
#include "FrameKey.hpp"
#include "IPacket.hpp"
#include "PacketStream.hpp"
#include "PayloadParts.hpp"
#include "SealedFrame.hpp"

namespace FastTransport::Protocol {

Opener::Opener()
    : _decrypted(FrameCipher::BufferSize)
    , _compressed(FrameHeader::MaxPlainSize)
    , _plain(FrameHeader::MaxPlainSize)
{
}

std::optional<SealedInfo> Opener::Inspect(const PayloadParts& sealed, std::size_t payloadSize)
{
    PartsReader reader(sealed);
    SealedInfo info;
    std::size_t filled = 0; // of the last packet, as PacketFiller does it
    // At least one: Seal makes a frame for no data, too.
    while (info.frames == 0 || reader.GetLeft() != 0) {
        const auto header = FrameHeader::Read(reader);
        if (!header) {
            return std::nullopt;
        }
        if (info.frames == 0) {
            info.firstNumber = header->number;
        }
        // Seal takes numbers in a row.
        if (header->number - info.firstNumber != info.frames || header->number == std::numeric_limits<std::uint64_t>::max()) {
            return std::nullopt;
        }
        ++info.frames;
        info.plainSize += header->plainSize;
        for (filled += header->plainSize; filled > payloadSize; filled -= payloadSize) {
            ++info.packets;
        }
        if (header->endsPacket) {
            info.packets += filled == payloadSize ? 2 : 1;
            filled = 0;
        }
        reader.Skip(header->storedSize + FrameCipher::TagSize);
    }
    return info;
}

std::expected<IPacket::List, OpenError> Opener::Open(const PayloadParts& sealed, const FrameKeys& keys, const MessageContext& context, IPacket::List& free)
{
    if (free.empty()) {
        return std::unexpected(OpenError::NotEnoughPackets);
    }
    const auto info = Inspect(sealed, free.front()->GetCapacity());
    if (!info) {
        return std::unexpected(OpenError::Malformed);
    }
    if (free.size() < info->packets) {
        return std::unexpected(OpenError::NotEnoughPackets);
    }

    // Numbers in a row, so there is one for those between them too.
    if (keys.Find(info->firstNumber) == nullptr || keys.Find(info->firstNumber + info->frames - 1) == nullptr) {
        return std::unexpected(OpenError::Forged);
    }

    FrameCipher cipher(keys, _decrypted);
    PartsReader reader(sealed);
    PacketFiller filler(free.TryGenerate(info->packets), 0);
    std::optional<OpenError> error;
    for (std::uint32_t index = 0; index < info->frames && !error; ++index) {
        // Inspect has read it already.
        const auto header = FrameHeader::Read(reader).value_or(FrameHeader {});
        error = OpenFrame(cipher, reader, filler, header, header.Authenticate(context, index, index + 1 == info->frames));
        if (!error && header.endsPacket) {
            filler.EndPacket();
        }
    }
    auto packets = filler.Finish(free);
    if (error) {
        packets.splice(std::move(free));
        free = std::move(packets);
        return std::unexpected(*error);
    }
    return packets;
}

std::optional<OpenError> Opener::OpenFrame(FrameCipher& cipher, PartsReader& reader, PacketFiller& filler, const FrameHeader& header, const FrameHeader::Authenticated& authenticated)
{
    cipher.Begin(header.number, authenticated);
    auto compressed = std::span(_compressed).first(header.codec == Codec::None ? 0 : header.storedSize);
    for (std::size_t left = header.storedSize; left != 0;) {
        const auto input = reader.GetNext();
        const auto output = compressed.empty() ? filler.GetNext() : compressed;
        const std::size_t taken = std::min({ left, input.size(), output.size() });
        if (compressed.empty()) {
            cipher.UpdatePastCache(input.first(taken), output.first(taken));
        } else {
            cipher.Update(input.first(taken), output.first(taken)); // read at once
        }
        reader.Skip(taken);
        left -= taken;
        if (compressed.empty()) {
            filler.Advance(taken);
        } else {
            compressed = compressed.subspan(taken);
        }
    }
    FrameCipher::Tag tag {};
    if (!reader.Read(tag)) {
        return OpenError::Malformed;
    }
    if (!cipher.FinishOpened(tag)) {
        return OpenError::Forged;
    }
    // Only now: what LZ4 gets was made by the other side.
    if (header.codec == Codec::Lz4 && !Decompress(filler, header)) {
        return OpenError::Malformed;
    }
    return std::nullopt;
}

bool Opener::Decompress(PacketFiller& filler, const FrameHeader& header)
{
    const auto next = filler.GetNext();
    const bool fits = next.size() >= header.plainSize;
    const auto output = (fits ? next : std::span(_plain)).first(header.plainSize);
    // NOLINTBEGIN(cppcoreguidelines-pro-type-reinterpret-cast)
    const int size = LZ4_decompress_safe(reinterpret_cast<const char*>(_compressed.data()), reinterpret_cast<char*>(output.data()),
        static_cast<int>(header.storedSize), static_cast<int>(output.size()));
    // NOLINTEND(cppcoreguidelines-pro-type-reinterpret-cast)
    if (std::cmp_not_equal(size, output.size())) {
        return false;
    }
    if (fits) {
        filler.Advance(output.size());
    } else {
        filler.Write(output);
    }
    return true;
}

} // namespace FastTransport::Protocol
