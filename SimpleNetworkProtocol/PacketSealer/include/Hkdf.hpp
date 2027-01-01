#pragma once

#include <array>
#include <cstddef>
#include <span>

namespace FastTransport::Protocol {

using Secret = std::array<std::byte, 32>;

// HKDF with SHA-256 (RFC 5869): a new secret from another one. `info` says what it is for.
[[nodiscard]] Secret DeriveSecret(std::span<const std::byte> secret, std::span<const std::byte> salt, std::span<const std::byte> info);

// Overwrites it in the memory, which an ordinary assignment need not do.
void Wipe(Secret& secret) noexcept;

} // namespace FastTransport::Protocol
