#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "FrameCipher.hpp"
#include "IPacket.hpp"
#include "PacketStream.hpp"
#include "PayloadParts.hpp"
#include "SealedFrame.hpp"
#include "SessionKeys.hpp"

namespace FastTransport::Protocol {

// Compresses and encrypts data in one pass: a frame is compressed into a buffer in the
// CPU's cache and encrypted from there into the packets that are sent. So what goes to
// the memory is only the result.
//
// For one thread: each has its own, with the same SessionKeys. Frames do not depend on
// each other, so several threads may work on different messages.
class Sealer {
public:
    // Of LZ4: a larger one is faster and compresses less.
    using Acceleration = std::uint8_t;
    static constexpr Acceleration NoCompression = 0;

    explicit Sealer(std::shared_ptr<SessionKeys> keys);

    // `plain` is only read: others may read it too. The result begins after `reserved`
    // bytes of its first packet, which are the caller's to fill and are not protected.
    // It takes its packets from `free`. Nothing if these may be too few (CountPackets), and
    // then `free` has all of them.
    //
    // `ends` are the places in `plain`, in order, where a packet ends that is not full. The
    // data is opened into packets that end there too. Nothing need be said of the last one.
    [[nodiscard]] std::optional<IPacket::List> Seal(const PayloadParts& plain, std::span<const std::size_t> ends, const MessageContext& context, IPacket::List& free, Acceleration acceleration, std::size_t reserved);

    // Enough whether the data can be compressed or not.
    [[nodiscard]] static std::size_t CountPackets(const PayloadParts& plain, std::span<const std::size_t> ends, std::size_t payloadSize, std::size_t reserved);

private:
    // A part of at least this size makes frames of its own, which need not be copied to be
    // compressed. Smaller ones are gathered: a small frame compresses badly.
    static constexpr std::size_t LeastWholePart = 4096;
    // Compressing less than this gains nothing.
    static constexpr std::size_t LeastToCompress = 256;

    struct Frame {
        std::uint32_t size;
        bool endsPacket;
    } __attribute__((aligned(8)));

    // Calls `add` with each frame.
    template <class Add>
    static void SplitIntoFrames(const PayloadParts& plain, std::span<const std::size_t> ends, const Add& add);
    // The next `size` bytes in one piece, copied if they are not.
    [[nodiscard]] std::span<const std::byte> Gather(PartsReader& reader, std::size_t size);
    // Empty if it saves too little.
    [[nodiscard]] std::span<const std::byte> Compress(std::span<const std::byte> plain, Acceleration acceleration);

    std::shared_ptr<SessionKeys> _keys;
    FrameCipher _cipher;
    std::vector<Frame> _frames;
    std::vector<std::byte> _gathered;
    std::vector<std::byte> _compressed;
    std::vector<std::uint64_t> _lz4State;
};

} // namespace FastTransport::Protocol
