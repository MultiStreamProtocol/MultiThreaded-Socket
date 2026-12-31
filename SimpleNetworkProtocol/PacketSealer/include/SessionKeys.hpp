#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>

#include "FrameKey.hpp"
#include "Hkdf.hpp"
#include "ReplayWindow.hpp"

namespace FastTransport::Protocol {

// Who sends what the keys are for.
enum class Direction : std::uint8_t {
    ClientToServer,
    ServerToClient,
};

// The keys of one session in one direction, one after the other. Each comes from a secret that
// is replaced by one made from it, as in TLS 1.3, and there is no way back: who reads the memory gets
// the keys of what is sent from then on, but not those of what was sent before.
//
// For one thread at a time.
class KeyChain {
public:
    // `index` is that of the first key.
    KeyChain(const Secret& secret, Direction direction, CipherType cipher, FrameKey::Use use, std::uint64_t index);
    KeyChain(const KeyChain&) = delete;
    KeyChain(KeyChain&&) = delete;
    KeyChain& operator=(const KeyChain&) = delete;
    KeyChain& operator=(KeyChain&&) = delete;
    ~KeyChain();

    [[nodiscard]] const std::shared_ptr<FrameKey>& GetCurrent() const noexcept { return _current; }
    void Advance();

private:
    void ReplaceSecret();
    [[nodiscard]] std::shared_ptr<FrameKey> MakeKey(std::uint64_t index) const;

    Secret _secret; // makes the current key and the next secret
    CipherType _cipher;
    FrameKey::Use _use;
    std::shared_ptr<FrameKey> _current;
};

// For the side that seals: it gives each frame its number, and the key for that.
//
// A number used twice with one key breaks AES-GCM. So the secret must be a new one for
// each session, and all who seal in this direction share this object. Any thread may use it.
class SentKeys {
public:
    struct Numbered {
        // The first of the numbers in a row that nobody else gets.
        std::uint64_t first = 0;
        FrameKeys keys;
    } __attribute__((aligned(64)));

    // `first` is the number of the first frame: 0, but for tests.
    SentKeys(const Secret& secret, Direction direction, CipherType cipher, std::uint64_t first);

    // For the frames of one message: at least one, at most FrameKey::Frames.
    [[nodiscard]] Numbered Take(std::uint64_t count);

private:
    std::mutex _mutex;
    // Under _mutex.
    KeyChain _chain;
    std::uint64_t _next;
};

// For the side that opens. The frames say their numbers, which nobody may use twice (ReplayWindow).
//
// For one thread, which asks before the frames are opened, as they are opened on several. So a forged
// number is remembered too: the caller has to end the connection when a frame turns out to be forged.
class ReceivedKeys {
public:
    ReceivedKeys(const Secret& secret, Direction direction, CipherType cipher, std::uint64_t first);

    // For `count` numbers in a row (SealedInfo). Nothing if one of them came before, is too
    // old, or so far ahead that nobody can have sent it yet.
    [[nodiscard]] std::optional<FrameKeys> Accept(std::uint64_t first, std::uint64_t count);

private:
    ReplayWindow _replay;
    KeyChain _chain;
    // For frames that were overtaken, until ReplayWindow refuses them.
    std::shared_ptr<FrameKey> _previous;
};

} // namespace FastTransport::Protocol
