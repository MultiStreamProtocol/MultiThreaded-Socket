#include "SessionKeys.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/params.h>
#include <stdexcept>
#include <string>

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
    // HKDF (RFC 5869). What the key is for goes into `info`.
    constexpr std::size_t InfoSize = sizeof(_direction) + sizeof(_cipher) + sizeof(keyIndex);
    std::array<std::byte, InfoSize> info {};
    info[0] = static_cast<std::byte>(_direction);
    info[1] = static_cast<std::byte>(_cipher);
    std::memcpy(&info[2], &keyIndex, sizeof(keyIndex));

    std::string digest = "SHA256";
    Secret secret = _secret;
    const std::array<OSSL_PARAM, 4> parameters {
        OSSL_PARAM_construct_utf8_string(OSSL_KDF_PARAM_DIGEST, digest.data(), 0),
        OSSL_PARAM_construct_octet_string(OSSL_KDF_PARAM_KEY, secret.data(), secret.size()),
        OSSL_PARAM_construct_octet_string(OSSL_KDF_PARAM_INFO, info.data(), info.size()),
        OSSL_PARAM_construct_end(),
    };

    const std::unique_ptr<EVP_KDF, decltype(&EVP_KDF_free)> kdf(EVP_KDF_fetch(nullptr, "HKDF", nullptr), &EVP_KDF_free);
    const std::unique_ptr<EVP_KDF_CTX, decltype(&EVP_KDF_CTX_free)> context(EVP_KDF_CTX_new(kdf.get()), &EVP_KDF_CTX_free);
    std::array<unsigned char, sizeof(Key)> derived {};
    const bool made = context != nullptr && EVP_KDF_derive(context.get(), derived.data(), derived.size(), parameters.data()) == 1;
    OPENSSL_cleanse(secret.data(), secret.size());
    if (!made) {
        throw std::runtime_error("SessionKeys: cannot make a key");
    }
    Key key {};
    std::memcpy(key.data(), derived.data(), key.size());
    OPENSSL_cleanse(derived.data(), derived.size());
    return key;
}

} // namespace FastTransport::Protocol
