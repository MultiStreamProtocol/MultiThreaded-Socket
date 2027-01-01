#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <openssl/types.h>
#include <optional>
#include <span>

#include "Hkdf.hpp"
#include "KeyRing.hpp"

namespace FastTransport::Protocol {

// What the headers of SYN and SYN-ACK say. Changing it is noticed.
struct HandshakeContext {
    // The connection IDs of the two sides, and the program that connects.
    std::uint16_t connecting = 0;
    std::uint16_t accepting = 0;
    std::uint32_t instance = 0;
} __attribute__((aligned(8)));

// Gives both sides a new secret for a session with one round trip: each sends an X25519
// key made for this session, and proves with a key of the KeyRing that it is no stranger.
// Who gets that key later still cannot read what was recorded before.
//
// This is the side that connects; the other one only needs Answer. An old hello that is
// sent again is answered too, but whoever sent it cannot make the secret.
class Handshake {
public:
    // Version, ID of the key, X25519 key, proof.
    static constexpr std::size_t MessageSize = (2 * sizeof(std::uint32_t)) + (2 * sizeof(Secret));
    using Message = std::array<std::byte, MessageSize>;

    struct Answered {
        // For the SYN-ACK. The same one answers a repeated SYN.
        Message answer;
        Secret secret;
    } __attribute__((aligned(128)));

    explicit Handshake(std::shared_ptr<const KeyRing> keys);

    // For the SYN, each time it is sent. The other side has no connection ID yet.
    [[nodiscard]] Message MakeHello(const HandshakeContext& context) const;
    // Nothing if the answer is not one to this hello by somebody who has the key.
    [[nodiscard]] std::optional<Secret> Finish(std::span<const std::byte> answer, const HandshakeContext& context) const;

    // Cheap: whether a SYN comes from somebody who has a key.
    [[nodiscard]] static bool IsGenuine(const KeyRing& keys, std::span<const std::byte> hello, const HandshakeContext& context);
    // Nothing if it is not genuine.
    [[nodiscard]] static std::optional<Answered> Answer(const KeyRing& keys, std::span<const std::byte> hello, const HandshakeContext& context);

private:
    struct FreeKey {
        void operator()(EVP_PKEY* key) const noexcept; // NOLINT(fuchsia-overloaded-operator)
    };
    using PrivateKey = std::unique_ptr<EVP_PKEY, FreeKey>;
    using PublicKey = Secret;

    [[nodiscard]] static PrivateKey MakePrivateKey();
    [[nodiscard]] static PublicKey GetPublicKey(const PrivateKey& key);
    // Nothing for a key with which the result would be known to all.
    [[nodiscard]] static std::optional<Secret> Agree(const PrivateKey& mine, std::span<const std::byte> theirs);

    std::shared_ptr<const KeyRing> _keys;
    PrivateKey _privateKey;
};

} // namespace FastTransport::Protocol
