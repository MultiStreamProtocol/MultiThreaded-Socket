#include "Hkdf.hpp"

#include <array>
#include <cstddef>
#include <memory>
#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/params.h>
#include <span>
#include <stdexcept>
#include <string>

namespace FastTransport::Protocol {

namespace {
    OSSL_PARAM MakeBytes(const char* name, std::span<const std::byte> bytes)
    {
        return OSSL_PARAM_construct_octet_string(name, const_cast<std::byte*>(bytes.data()), bytes.size()); // NOLINT(cppcoreguidelines-pro-type-const-cast): it is only read
    }
} // namespace

Secret DeriveSecret(std::span<const std::byte> secret, std::span<const std::byte> salt, std::span<const std::byte> info)
{
    std::string digest = "SHA256";
    const std::array<OSSL_PARAM, 5> parameters {
        OSSL_PARAM_construct_utf8_string(OSSL_KDF_PARAM_DIGEST, digest.data(), 0),
        MakeBytes(OSSL_KDF_PARAM_KEY, secret),
        MakeBytes(OSSL_KDF_PARAM_INFO, info),
        salt.empty() ? OSSL_PARAM_construct_end() : MakeBytes(OSSL_KDF_PARAM_SALT, salt),
        OSSL_PARAM_construct_end(),
    };
    const std::unique_ptr<EVP_KDF, decltype(&EVP_KDF_free)> kdf(EVP_KDF_fetch(nullptr, "HKDF", nullptr), &EVP_KDF_free);
    const std::unique_ptr<EVP_KDF_CTX, decltype(&EVP_KDF_CTX_free)> context(EVP_KDF_CTX_new(kdf.get()), &EVP_KDF_CTX_free);
    Secret derived {};
    if (context == nullptr || EVP_KDF_derive(context.get(), reinterpret_cast<unsigned char*>(derived.data()), derived.size(), parameters.data()) != 1) { // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        throw std::runtime_error("HKDF failed");
    }
    return derived;
}

void Wipe(Secret& secret) noexcept { OPENSSL_cleanse(secret.data(), secret.size()); }

} // namespace FastTransport::Protocol
