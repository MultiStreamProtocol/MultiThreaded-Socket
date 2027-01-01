#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <openssl/types.h>
#include <utility>
#include <vector>

#include "Hkdf.hpp"

namespace FastTransport::Protocol {

enum class CipherType : std::uint8_t {
    Aes256Gcm,
    Aes128Gcm,
};

// One key for many frames, with all that OpenSSL makes of it. It is wiped from the memory with the
// last message that needs it: nobody else keeps a copy. Any thread may use it.
class FrameKey {
public:
    // So many frames have the same key: at most 128 GB, far below what AES-GCM allows.
    static constexpr std::uint64_t Frames = std::uint64_t { 1 } << 22U;

    enum class Use : std::uint8_t {
        Seal,
        Open,
    };

    struct FreeContext {
        void operator()(EVP_CIPHER_CTX* context) const noexcept; // NOLINT(fuchsia-overloaded-operator)
    };
    using Context = std::unique_ptr<EVP_CIPHER_CTX, FreeContext>;

    // `index`: it is for the frames with the numbers from index * Frames on. `key` is wiped.
    FrameKey(std::uint64_t index, Secret& key, CipherType cipher, Use use);
    FrameKey(const FrameKey&) = delete;
    FrameKey(FrameKey&&) = delete;
    FrameKey& operator=(const FrameKey&) = delete;
    FrameKey& operator=(FrameKey&&) = delete;
    ~FrameKey();

    [[nodiscard]] static constexpr std::uint64_t GetIndex(std::uint64_t number) noexcept { return number / Frames; }
    [[nodiscard]] std::uint64_t GetIndex() const noexcept { return _index; }

    // Has the key already. For one thread, which gives it back: to make one takes longer than
    // to encrypt a small frame.
    [[nodiscard]] Context TakeContext();
    void GiveBack(Context context);

private:
    std::uint64_t _index;
    Secret _key;
    CipherType _cipher;
    Use _use;
    std::mutex _mutex;
    std::vector<Context> _idle; // under _mutex
};

// The keys for the frames of one message: two if the key changes within it.
class FrameKeys {
public:
    FrameKeys() = default;
    // `second` may be null.
    FrameKeys(std::shared_ptr<FrameKey> first, std::shared_ptr<FrameKey> second)
        : _keys { std::move(first), std::move(second) }
    {
    }

    // Null if it has none for this number.
    [[nodiscard]] std::shared_ptr<FrameKey> Find(std::uint64_t number) const noexcept;

private:
    std::array<std::shared_ptr<FrameKey>, 2> _keys;
};

} // namespace FastTransport::Protocol
