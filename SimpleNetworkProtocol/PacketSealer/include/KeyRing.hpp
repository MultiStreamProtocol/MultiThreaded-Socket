#pragma once

#include <cstdint>
#include <filesystem>
#include <istream>
#include <utility>
#include <vector>

#include "Hkdf.hpp"

namespace FastTransport::Protocol {

// The secrets both computers share, from a file. A line has the ID of a key, a space and
// its 64 hexadecimal digits; `#` begins a comment. The connecting side uses the first
// one, the accepting side takes any of them. So a key can be replaced while both run.
class KeyRing {
public:
    // Throws std::runtime_error, also if others may read the file.
    [[nodiscard]] static KeyRing Load(const std::filesystem::path& path);
    // Throws std::runtime_error. The message never has a key in it.
    [[nodiscard]] static KeyRing Parse(std::istream& text);

    KeyRing(const KeyRing&) = delete;
    KeyRing(KeyRing&&) noexcept = default;
    KeyRing& operator=(const KeyRing&) = delete;
    KeyRing& operator=(KeyRing&&) = delete;
    ~KeyRing();

    [[nodiscard]] std::uint32_t GetFirstId() const { return _keys.front().first; }
    // Null if there is none.
    [[nodiscard]] const Secret* Find(std::uint32_t keyId) const;

private:
    KeyRing() = default;

    std::vector<std::pair<std::uint32_t, Secret>> _keys;
};

} // namespace FastTransport::Protocol
