#include "Handshake.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/types.h>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include "Hkdf.hpp"
#include "KeyRing.hpp"

namespace FastTransport::Protocol {

namespace {

    constexpr std::uint32_t Version = 1;
    constexpr std::size_t KeyIdOffset = sizeof(Version);
    constexpr std::size_t PublicKeyOffset = KeyIdOffset + sizeof(std::uint32_t);
    constexpr std::size_t ProofOffset = PublicKeyOffset + sizeof(Secret);

    // What a proof or a secret is for: one can never be taken for another.
    constexpr std::string_view HelloLabel = "SNP hello";
    constexpr std::string_view AnswerLabel = "SNP answer";
    constexpr std::string_view SecretLabel = "SNP secret";

    using Bytes = std::vector<std::byte>;

    template <class T>
    void Append(Bytes& bytes, const T& value)
    {
        bytes.append_range(std::as_bytes(std::span(&value, 1)));
    }

    // Everything both sides know of the handshake.
    Bytes MakeTranscript(std::string_view label, const HandshakeContext& context, std::span<const std::byte> hello, std::span<const std::byte> answer)
    {
        Bytes bytes;
        bytes.append_range(std::as_bytes(std::span(label)));
        Append(bytes, context.connecting);
        Append(bytes, context.accepting);
        Append(bytes, context.instance);
        bytes.append_range(hello);
        bytes.append_range(answer);
        return bytes;
    }

    Secret Prove(const Secret& key, const Bytes& transcript)
    {
        Secret proof {};
        std::size_t size = 0;
        // NOLINTBEGIN(cppcoreguidelines-pro-type-reinterpret-cast)
        const auto* const made = EVP_Q_mac(nullptr, "HMAC", nullptr, "SHA256", nullptr, key.data(), key.size(),
            reinterpret_cast<const unsigned char*>(transcript.data()), transcript.size(),
            reinterpret_cast<unsigned char*>(proof.data()), proof.size(), &size);
        // NOLINTEND(cppcoreguidelines-pro-type-reinterpret-cast)
        if (made == nullptr || size != proof.size()) {
            throw std::runtime_error("Handshake: HMAC failed");
        }
        return proof;
    }

    std::uint32_t ReadNumber(std::span<const std::byte> bytes)
    {
        std::uint32_t number = 0;
        std::memcpy(&number, bytes.data(), sizeof(number));
        return number;
    }

    // Without the proof.
    Handshake::Message MakeMessage(std::uint32_t keyId, const Secret& publicKey)
    {
        Handshake::Message message {};
        std::memcpy(message.data(), &Version, sizeof(Version));
        std::memcpy(&message[KeyIdOffset], &keyId, sizeof(keyId));
        std::ranges::copy(publicKey, &message[PublicKeyOffset]);
        return message;
    }

    std::span<const std::byte> WithoutProof(std::span<const std::byte> message) { return message.first(ProofOffset); }

    bool IsProven(const Secret& key, const Bytes& transcript, std::span<const std::byte> message)
    {
        const Secret proof = Prove(key, transcript);
        return CRYPTO_memcmp(proof.data(), message.subspan(ProofOffset).data(), proof.size()) == 0;
    }

    // The key it names, if it is well-formed and we have that. The rest of the packet, which
    // SYN and SYN-ACK fill up, means nothing.
    const Secret* FindKey(const KeyRing& keys, std::span<const std::byte> message)
    {
        if (message.size() < Handshake::MessageSize || ReadNumber(message) != Version) {
            return nullptr;
        }
        return keys.Find(ReadNumber(message.subspan(KeyIdOffset)));
    }

    // `shared` is cleared.
    Secret MakeSecret(Secret& shared, const Secret& key, const HandshakeContext& context, std::span<const std::byte> hello, std::span<const std::byte> answer)
    {
        const Secret secret = DeriveSecret(shared, key, MakeTranscript(SecretLabel, context, hello, answer));
        OPENSSL_cleanse(shared.data(), shared.size());
        return secret;
    }

} // namespace

void Handshake::FreeKey::operator()(EVP_PKEY* key) const noexcept // NOLINT(fuchsia-overloaded-operator)
{
    EVP_PKEY_free(key);
}

Handshake::Handshake(std::shared_ptr<const KeyRing> keys)
    : _keys(std::move(keys))
    , _privateKey(MakePrivateKey())
{
}

Handshake::Message Handshake::MakeHello(const HandshakeContext& context) const
{
    const std::uint32_t keyId = _keys->GetFirstId();
    Message hello = MakeMessage(keyId, GetPublicKey(_privateKey));
    HandshakeContext known = context;
    known.accepting = 0;
    std::ranges::copy(Prove(*_keys->Find(keyId), MakeTranscript(HelloLabel, known, WithoutProof(hello), {})), &hello[ProofOffset]);
    return hello;
}

bool Handshake::IsGenuine(const KeyRing& keys, std::span<const std::byte> hello, const HandshakeContext& context)
{
    const Secret* const key = FindKey(keys, hello);
    HandshakeContext known = context;
    known.accepting = 0;
    return key != nullptr && IsProven(*key, MakeTranscript(HelloLabel, known, WithoutProof(hello), {}), hello);
}

std::optional<Handshake::Answered> Handshake::Answer(const KeyRing& keys, std::span<const std::byte> hello, const HandshakeContext& context)
{
    if (!IsGenuine(keys, hello, context)) {
        return std::nullopt;
    }
    const auto privateKey = MakePrivateKey();
    auto shared = Agree(privateKey, hello.subspan(PublicKeyOffset, sizeof(PublicKey)));
    if (!shared) {
        return std::nullopt;
    }
    const std::uint32_t keyId = ReadNumber(hello.subspan(KeyIdOffset));
    const Secret& key = *keys.Find(keyId);
    Message answer = MakeMessage(keyId, GetPublicKey(privateKey));
    const auto helloPart = WithoutProof(hello);
    std::ranges::copy(Prove(key, MakeTranscript(AnswerLabel, context, helloPart, WithoutProof(answer))), &answer[ProofOffset]);
    return Answered { .answer = answer, .secret = MakeSecret(*shared, key, context, helloPart, WithoutProof(answer)) };
}

std::optional<Secret> Handshake::Finish(std::span<const std::byte> answer, const HandshakeContext& context) const
{
    const std::uint32_t keyId = _keys->GetFirstId();
    const Secret* const key = FindKey(*_keys, answer);
    if (key == nullptr || ReadNumber(answer.subspan(KeyIdOffset)) != keyId) {
        return std::nullopt;
    }
    const Message hello = MakeMessage(keyId, GetPublicKey(_privateKey));
    const auto helloPart = WithoutProof(hello);
    if (!IsProven(*key, MakeTranscript(AnswerLabel, context, helloPart, WithoutProof(answer)), answer)) {
        return std::nullopt;
    }
    auto shared = Agree(_privateKey, answer.subspan(PublicKeyOffset, sizeof(PublicKey)));
    if (!shared) {
        return std::nullopt;
    }
    return MakeSecret(*shared, *key, context, helloPart, WithoutProof(answer));
}

Handshake::PrivateKey Handshake::MakePrivateKey()
{
    PrivateKey key(EVP_PKEY_Q_keygen(nullptr, nullptr, "X25519")); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    if (key == nullptr) {
        throw std::runtime_error("Handshake: cannot make a key");
    }
    return key;
}

Handshake::PublicKey Handshake::GetPublicKey(const PrivateKey& key)
{
    PublicKey bytes {};
    std::size_t size = bytes.size();
    if (EVP_PKEY_get_raw_public_key(key.get(), reinterpret_cast<unsigned char*>(bytes.data()), &size) != 1 || size != bytes.size()) { // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        throw std::runtime_error("Handshake: no public key");
    }
    return bytes;
}

std::optional<Secret> Handshake::Agree(const PrivateKey& mine, std::span<const std::byte> theirs)
{
    // NOLINTBEGIN(cppcoreguidelines-pro-type-reinterpret-cast)
    const PrivateKey peer(EVP_PKEY_new_raw_public_key(EVP_PKEY_X25519, nullptr, reinterpret_cast<const unsigned char*>(theirs.data()), theirs.size()));
    const std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> context(EVP_PKEY_CTX_new(mine.get(), nullptr), &EVP_PKEY_CTX_free);
    Secret shared {};
    std::size_t size = shared.size();
    // OpenSSL refuses a result of only zeros (RFC 7748, 6.1).
    const bool agreed = peer != nullptr && context != nullptr && EVP_PKEY_derive_init(context.get()) == 1
        && EVP_PKEY_derive_set_peer(context.get(), peer.get()) == 1
        && EVP_PKEY_derive(context.get(), reinterpret_cast<unsigned char*>(shared.data()), &size) == 1 && size == shared.size();
    // NOLINTEND(cppcoreguidelines-pro-type-reinterpret-cast)
    return agreed ? std::optional(shared) : std::nullopt;
}

} // namespace FastTransport::Protocol
