#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <vector>

#include "FrameCipher.hpp"
#include "IPacket.hpp"
#include "PayloadParts.hpp"
#include "SealedFrame.hpp"
#include "SessionKeys.hpp"

namespace FastTransport::Protocol {

enum class OpenError : std::uint8_t {
    // Nothing is wrong with the data: it can be opened again with more.
    NotEnoughPackets,
    // It is cut, or was never sealed.
    Malformed,
    // Somebody changed it, or it was sealed with another key or for another place.
    Forged,
};

// What the frames say of themselves. Only once they are opened it is sure to be true.
struct SealedInfo {
    std::uint64_t firstNumber = 0;
    std::uint32_t frames = 0;
    std::size_t plainSize = 0;
    // What the data fills once it is opened.
    std::size_t packets = 1;
} __attribute__((aligned(32)));

// The reverse of Sealer, for one thread as well.
class Opener {
public:
    explicit Opener(std::shared_ptr<const SessionKeys> keys);

    // `sealed` is what one call of Seal made, without the reserved bytes. The data fills
    // the packets one after another, taken from `free`. After an error `free` has all of
    // its packets again.
    //
    // It does not notice that the same data comes again: that is what ReplayWindow is for.
    [[nodiscard]] std::expected<IPacket::List, OpenError> Open(const PayloadParts& sealed, const MessageContext& context, IPacket::List& free);

    // Nothing if it is malformed. Cheap: it reads only the headers. `payloadSize` is that of
    // the packets it is opened into.
    [[nodiscard]] static std::optional<SealedInfo> Inspect(const PayloadParts& sealed, std::size_t payloadSize);

private:
    [[nodiscard]] std::optional<OpenError> OpenFrame(PartsReader& reader, PacketFiller& filler, const FrameHeader& header, const FrameHeader::Authenticated& authenticated);
    [[nodiscard]] bool Decompress(PacketFiller& filler, const FrameHeader& header);

    FrameCipher _cipher;
    std::vector<std::byte> _compressed;
    std::vector<std::byte> _plain;
};

} // namespace FastTransport::Protocol
