#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <openssl/types.h>
#include <optional>
#include <span>
#include <vector>

#include "SessionKeys.hpp"

namespace FastTransport::Protocol {

// AES-GCM for one frame after another, on one thread. It changes the key when the
// number of a frame needs another one.
class FrameCipher {
public:
    static constexpr std::size_t TagSize = 16;
    using Tag = std::array<std::byte, TagSize>;

    enum class Mode : std::uint8_t {
        Seal,
        Open,
    };

    FrameCipher(std::shared_ptr<const SessionKeys> keys, Mode mode);

    // `authenticated` is not encrypted, but the tag covers it.
    void Begin(std::uint64_t number, std::span<const std::byte> authenticated);
    // `output` has the size of `input`. The parts of a frame may have any size.
    void Update(std::span<const std::byte> input, std::span<std::byte> output);
    // The same, but large parts of the output go to the memory past the CPU's cache (StreamCopy).
    void UpdatePastCache(std::span<const std::byte> input, std::span<std::byte> output);
    [[nodiscard]] Tag FinishSealed();
    // False: somebody changed the frame, and nothing of the output may be used.
    [[nodiscard]] bool FinishOpened(Tag tag);

private:
    // Fits into the L1 cache with its input.
    static constexpr std::size_t BufferSize = 8192;
    // Who gets a small message reads it at once.
    static constexpr std::size_t LeastPastCache = 1024;

    struct FreeContext {
        void operator()(EVP_CIPHER_CTX* context) const noexcept; // NOLINT(fuchsia-overloaded-operator)
    };

    std::shared_ptr<const SessionKeys> _keys;
    std::unique_ptr<EVP_CIPHER_CTX, FreeContext> _context;
    int _encrypts;
    std::optional<std::uint64_t> _keyIndex;
    std::vector<std::byte> _buffer;
};

} // namespace FastTransport::Protocol
