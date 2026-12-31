#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

namespace FastTransport::Protocol {

enum class CipherType : std::uint8_t {
    Aes256Gcm,
    Aes128Gcm,
};

// Who sends what the keys are for.
enum class Direction : std::uint8_t {
    ClientToServer,
    ServerToClient,
};

// The keys for the frames of one session in one direction, and their numbers. The side
// that seals takes the numbers; the other side reads them from the frames.
//
// A number used twice with one key breaks AES-GCM. So the secret must be a new one for
// each session, and all who seal in this direction share this object.
//
// Any thread may use it.
class SessionKeys {
public:
    static constexpr std::size_t SecretSize = 32;
    using Secret = std::array<std::byte, SecretSize>;
    // Of which a cipher may use only the first bytes.
    using Key = std::array<std::byte, 32>;

    // So many frames have the same key: at most 128 GB, far below what AES-GCM allows.
    static constexpr std::uint64_t FramesPerKey = std::uint64_t { 1 } << 22U;

    // `first` is the number of the first frame: 0, but for tests.
    SessionKeys(const Secret& secret, Direction direction, CipherType cipher, std::uint64_t first);
    SessionKeys(const SessionKeys&) = delete;
    SessionKeys(SessionKeys&&) = delete;
    SessionKeys& operator=(const SessionKeys&) = delete;
    SessionKeys& operator=(SessionKeys&&) = delete;
    ~SessionKeys();

    // Returns the first of `count` numbers in a row that nobody else gets.
    [[nodiscard]] std::uint64_t TakeNumbers(std::uint64_t count) noexcept { return _next.fetch_add(count, std::memory_order_relaxed); }
    [[nodiscard]] static constexpr std::uint64_t GetKeyIndex(std::uint64_t number) noexcept { return number / FramesPerKey; }
    [[nodiscard]] Key MakeKey(std::uint64_t keyIndex) const;
    [[nodiscard]] CipherType GetCipher() const noexcept { return _cipher; }

private:
    Secret _secret;
    Direction _direction;
    CipherType _cipher;
    std::atomic<std::uint64_t> _next;
};

} // namespace FastTransport::Protocol
