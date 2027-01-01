#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

#include "FrameKey.hpp"

namespace FastTransport::Protocol {

// AES-GCM for the frames of one message, one after another, on one thread. It keeps nothing of the
// keys once it is gone.
class FrameCipher {
public:
    static constexpr std::size_t TagSize = 16;
    using Tag = std::array<std::byte, TagSize>;
    // Fits into the L1 cache with its input.
    static constexpr std::size_t BufferSize = 8192;

    // `buffer` of BufferSize is for UpdatePastCache, and must outlive this.
    FrameCipher(FrameKeys keys, std::span<std::byte> buffer);
    FrameCipher(const FrameCipher&) = delete;
    FrameCipher(FrameCipher&&) = delete;
    FrameCipher& operator=(const FrameCipher&) = delete;
    FrameCipher& operator=(FrameCipher&&) = delete;
    ~FrameCipher();

    // `authenticated` is not encrypted, but the tag covers it. There must be a key for `number`.
    void Begin(std::uint64_t number, std::span<const std::byte> authenticated);
    // `output` has the size of `input`. The parts of a frame may have any size.
    void Update(std::span<const std::byte> input, std::span<std::byte> output);
    // The same, but large parts of the output go to the memory past the CPU's cache (StreamCopy).
    void UpdatePastCache(std::span<const std::byte> input, std::span<std::byte> output);
    [[nodiscard]] Tag FinishSealed();
    // False: somebody changed the frame, and nothing of the output may be used.
    [[nodiscard]] bool FinishOpened(Tag tag);

private:
    // Who gets a small message reads it at once.
    static constexpr std::size_t LeastPastCache = 1024;

    void GiveBackContext();

    FrameKeys _keys;
    std::span<std::byte> _buffer;
    std::shared_ptr<FrameKey> _key;
    FrameKey::Context _context;
};

} // namespace FastTransport::Protocol
