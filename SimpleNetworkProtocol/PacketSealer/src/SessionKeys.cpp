#include "SessionKeys.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "FrameKey.hpp"
#include "Hkdf.hpp"
#include "ReplayWindow.hpp"

namespace FastTransport::Protocol {

namespace {
    // What a secret is for: one can never be taken for another.
    constexpr std::string_view KeyLabel = "SNP key";
    constexpr std::string_view NextLabel = "SNP next";

    std::span<const std::byte> ToBytes(std::string_view label) { return std::as_bytes(std::span(label)); }
} // namespace

KeyChain::KeyChain(const Secret& secret, Direction direction, CipherType cipher, FrameKey::Use use, std::uint64_t index)
    : _secret(DeriveSecret(secret, {}, std::array { static_cast<std::byte>(direction), static_cast<std::byte>(cipher) }))
    , _cipher(cipher)
    , _use(use)
{
    for (std::uint64_t passed = 0; passed < index; ++passed) {
        ReplaceSecret();
    }
    _current = MakeKey(index);
}

KeyChain::~KeyChain() { Wipe(_secret); }

void KeyChain::Advance()
{
    ReplaceSecret();
    _current = MakeKey(_current->GetIndex() + 1);
}

void KeyChain::ReplaceSecret()
{
    auto next = DeriveSecret(_secret, {}, ToBytes(NextLabel));
    _secret = next;
    Wipe(next);
}

std::shared_ptr<FrameKey> KeyChain::MakeKey(std::uint64_t index) const
{
    auto key = DeriveSecret(_secret, {}, ToBytes(KeyLabel));
    return std::make_shared<FrameKey>(index, key, _cipher, _use);
}

SentKeys::SentKeys(const Secret& secret, Direction direction, CipherType cipher, std::uint64_t first)
    : _chain(secret, direction, cipher, FrameKey::Use::Seal, FrameKey::GetIndex(first))
    , _next(first)
{
}

SentKeys::Numbered SentKeys::Take(std::uint64_t count)
{
    if (count == 0 || count > FrameKey::Frames) {
        throw std::invalid_argument("SentKeys: a message of no frames, or of too many");
    }
    const std::scoped_lock lock(_mutex);
    const std::uint64_t first = _next;
    _next += count;
    if (_chain.GetCurrent()->GetIndex() != FrameKey::GetIndex(first)) {
        _chain.Advance();
    }
    auto key = _chain.GetCurrent();
    if (key->GetIndex() == FrameKey::GetIndex(_next - 1)) {
        return { .first = first, .keys = FrameKeys(std::move(key), nullptr) };
    }
    _chain.Advance();
    return { .first = first, .keys = FrameKeys(std::move(key), _chain.GetCurrent()) };
}

ReceivedKeys::ReceivedKeys(const Secret& secret, Direction direction, CipherType cipher, std::uint64_t first)
    : _chain(secret, direction, cipher, FrameKey::Use::Open, FrameKey::GetIndex(first))
{
}

std::optional<FrameKeys> ReceivedKeys::Accept(std::uint64_t first, std::uint64_t count)
{
    // A key lasts much longer than frames can overtake each other. Without this, one forged number
    // would let us make keys for ever.
    const std::uint64_t next = _chain.GetCurrent()->GetIndex() + 1;
    if (FrameKey::GetIndex(first) > next || !_replay.Accept(first, count)) {
        return std::nullopt;
    }
    const std::uint64_t last = first + count - 1;
    if (FrameKey::GetIndex(last) > next) {
        return std::nullopt;
    }
    if (FrameKey::GetIndex(last) == next) {
        _previous = _chain.GetCurrent();
        _chain.Advance();
    }
    // The older one may be missing only for numbers that were refused above.
    FrameKeys keys(_chain.GetCurrent(), _previous);
    if (keys.Find(first) == nullptr) {
        return std::nullopt;
    }
    const bool needsPrevious = keys.Find(first) == _previous;
    if (_replay.GetOldest() >= _chain.GetCurrent()->GetIndex() * FrameKey::Frames) {
        _previous.reset();
    }
    return needsPrevious ? std::move(keys) : FrameKeys(_chain.GetCurrent(), nullptr);
}

} // namespace FastTransport::Protocol
