#include "FrameCipher.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/types.h>
#include <span>
#include <stdexcept>
#include <utility>

#include "SessionKeys.hpp"
#include "StreamCopy.hpp"

namespace FastTransport::Protocol {

namespace {

    constexpr std::size_t NonceSize = 12;

    void Check(int result)
    {
        if (result != 1) {
            throw std::runtime_error("FrameCipher: OpenSSL failed");
        }
    }

    const unsigned char* ToOpenSsl(const std::byte* bytes) { return reinterpret_cast<const unsigned char*>(bytes); } // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    unsigned char* ToOpenSsl(std::byte* bytes) { return reinterpret_cast<unsigned char*>(bytes); } // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)

} // namespace

void FrameCipher::FreeContext::operator()(EVP_CIPHER_CTX* context) const noexcept // NOLINT(fuchsia-overloaded-operator)
{
    EVP_CIPHER_CTX_free(context);
}

FrameCipher::FrameCipher(std::shared_ptr<const SessionKeys> keys, Mode mode)
    : _keys(std::move(keys))
    , _context(EVP_CIPHER_CTX_new())
    , _encrypts(mode == Mode::Seal ? 1 : 0)
    , _buffer(BufferSize)
{
    if (_context == nullptr) {
        throw std::runtime_error("FrameCipher: no context");
    }
}

void FrameCipher::Begin(std::uint64_t number, std::span<const std::byte> authenticated)
{
    if (const auto keyIndex = SessionKeys::GetKeyIndex(number); _keyIndex != keyIndex) {
        _keyIndex.reset();
        auto key = _keys->MakeKey(keyIndex);
        const EVP_CIPHER* const cipher = _keys->GetCipher() == CipherType::Aes128Gcm ? EVP_aes_128_gcm() : EVP_aes_256_gcm();
        const int result = EVP_CipherInit_ex2(_context.get(), cipher, ToOpenSsl(key.data()), nullptr, _encrypts, nullptr);
        OPENSSL_cleanse(key.data(), key.size());
        Check(result);
        _keyIndex = keyIndex;
    }
    std::array<std::byte, NonceSize> nonce {};
    std::memcpy(&nonce[NonceSize - sizeof(number)], &number, sizeof(number));
    Check(EVP_CipherInit_ex2(_context.get(), nullptr, nullptr, ToOpenSsl(nonce.data()), _encrypts, nullptr));
    int written = 0;
    Check(EVP_CipherUpdate(_context.get(), nullptr, &written, ToOpenSsl(authenticated.data()), static_cast<int>(authenticated.size())));
}

void FrameCipher::Update(std::span<const std::byte> input, std::span<std::byte> output)
{
    int written = 0;
    Check(EVP_CipherUpdate(_context.get(), ToOpenSsl(output.data()), &written, ToOpenSsl(input.data()), static_cast<int>(input.size())));
}

void FrameCipher::UpdatePastCache(std::span<const std::byte> input, std::span<std::byte> output)
{
    while (CanStream && input.size() >= LeastPastCache) {
        const std::size_t size = std::min(input.size(), _buffer.size());
        const auto part = std::span(_buffer).first(size);
        Update(input.first(size), part);
        StreamCopy(part, output.first(size));
        input = input.subspan(size);
        output = output.subspan(size);
    }
    if (!input.empty()) {
        Update(input, output);
    }
}

FrameCipher::Tag FrameCipher::FinishSealed()
{
    Tag tag {};
    int written = 0;
    Check(EVP_CipherFinal_ex(_context.get(), ToOpenSsl(tag.data()), &written));
    Check(EVP_CIPHER_CTX_ctrl(_context.get(), EVP_CTRL_AEAD_GET_TAG, static_cast<int>(tag.size()), tag.data()));
    return tag;
}

bool FrameCipher::FinishOpened(Tag tag)
{
    Check(EVP_CIPHER_CTX_ctrl(_context.get(), EVP_CTRL_AEAD_SET_TAG, static_cast<int>(tag.size()), tag.data()));
    std::array<std::byte, TagSize> rest {};
    int written = 0;
    return EVP_CipherFinal_ex(_context.get(), ToOpenSsl(rest.data()), &written) == 1;
}

} // namespace FastTransport::Protocol
