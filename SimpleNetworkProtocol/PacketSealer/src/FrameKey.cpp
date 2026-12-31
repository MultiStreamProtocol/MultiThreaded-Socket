#include "FrameKey.hpp"

#include <cstdint>
#include <memory>
#include <mutex>
#include <openssl/evp.h>
#include <openssl/types.h>
#include <stdexcept>
#include <utility>

#include "Hkdf.hpp"

namespace FastTransport::Protocol {

void FrameKey::FreeContext::operator()(EVP_CIPHER_CTX* context) const noexcept // NOLINT(fuchsia-overloaded-operator)
{
    // It wipes the key in it.
    EVP_CIPHER_CTX_free(context);
}

FrameKey::FrameKey(std::uint64_t index, Secret& key, CipherType cipher, Use use)
    : _index(index)
    , _key(key)
    , _cipher(cipher)
    , _use(use)
{
    Wipe(key);
}

FrameKey::~FrameKey() { Wipe(_key); }

FrameKey::Context FrameKey::TakeContext()
{
    {
        const std::scoped_lock lock(_mutex);
        if (!_idle.empty()) {
            auto context = std::move(_idle.back());
            _idle.pop_back();
            return context;
        }
    }
    Context context(EVP_CIPHER_CTX_new());
    const EVP_CIPHER* const cipher = _cipher == CipherType::Aes128Gcm ? EVP_aes_128_gcm() : EVP_aes_256_gcm();
    const auto* const key = reinterpret_cast<const unsigned char*>(_key.data()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    if (context == nullptr || EVP_CipherInit_ex2(context.get(), cipher, key, nullptr, _use == Use::Seal ? 1 : 0, nullptr) != 1) {
        throw std::runtime_error("FrameKey: OpenSSL failed");
    }
    return context;
}

void FrameKey::GiveBack(Context context)
{
    const std::scoped_lock lock(_mutex);
    _idle.push_back(std::move(context));
}

std::shared_ptr<FrameKey> FrameKeys::Find(std::uint64_t number) const noexcept
{
    for (const auto& key : _keys) {
        if (key != nullptr && key->GetIndex() == FrameKey::GetIndex(number)) {
            return key;
        }
    }
    return nullptr;
}

} // namespace FastTransport::Protocol
