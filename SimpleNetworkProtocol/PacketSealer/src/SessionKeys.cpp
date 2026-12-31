#include "SessionKeys.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <openssl/crypto.h>

#include "Hkdf.hpp"

namespace FastTransport::Protocol {

SessionKeys::SessionKeys(const Secret& secret, Direction direction, CipherType cipher, std::uint64_t first)
    : _secret(secret)
    , _direction(direction)
    , _cipher(cipher)
    , _next(first)
{
}

SessionKeys::~SessionKeys()
{
    OPENSSL_cleanse(_secret.data(), _secret.size());
}

SessionKeys::Key SessionKeys::MakeKey(std::uint64_t keyIndex) const
{
    constexpr std::size_t InfoSize = sizeof(_direction) + sizeof(_cipher) + sizeof(keyIndex);
    std::array<std::byte, InfoSize> info {};
    info[0] = static_cast<std::byte>(_direction);
    info[1] = static_cast<std::byte>(_cipher);
    std::memcpy(&info[2], &keyIndex, sizeof(keyIndex));
    return DeriveSecret(_secret, {}, info);
}

} // namespace FastTransport::Protocol
