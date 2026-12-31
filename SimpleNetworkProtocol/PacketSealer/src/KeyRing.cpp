#include "KeyRing.hpp"

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <istream>
#include <openssl/crypto.h>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include "Hkdf.hpp"

namespace FastTransport::Protocol {

namespace {

    template <class Number>
    std::optional<Number> ParseNumber(std::string_view text, int base)
    {
        Number number {};
        const char* const end = text.data() + text.size(); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        const auto [rest, error] = std::from_chars(text.data(), end, number, base); // NOLINT(bugprone-suspicious-stringview-data-usage)
        return error == std::errc {} && rest == end ? std::optional(number) : std::nullopt;
    }

    std::optional<Secret> ParseSecret(std::string_view digits)
    {
        Secret secret {};
        if (digits.size() != 2 * secret.size()) {
            return std::nullopt;
        }
        for (std::size_t i = 0; i < secret.size(); ++i) {
            const auto value = ParseNumber<std::uint8_t>(digits.substr(2 * i, 2), 16);
            if (!value) {
                return std::nullopt;
            }
            secret.at(i) = static_cast<std::byte>(*value);
        }
        return secret;
    }

} // namespace

KeyRing::~KeyRing()
{
    for (auto& [keyId, secret] : _keys) {
        OPENSSL_cleanse(secret.data(), secret.size());
    }
}

KeyRing KeyRing::Load(const std::filesystem::path& path)
{
    using std::filesystem::perms;
    std::error_code error;
    const auto status = std::filesystem::status(path, error);
    if (error || !std::filesystem::exists(status)) {
        throw std::runtime_error("cannot read the key file " + path.string());
    }
    if ((status.permissions() & (perms::group_all | perms::others_all)) != perms::none) {
        throw std::runtime_error("others may use the key file " + path.string() + ": chmod 600 it");
    }
    std::ifstream file(path);
    if (!file) {
        throw std::runtime_error("cannot read the key file " + path.string());
    }
    return Parse(file);
}

KeyRing KeyRing::Parse(std::istream& text)
{
    KeyRing ring;
    std::string line;
    for (std::size_t number = 1; std::getline(text, line); ++number) {
        std::istringstream words(line.substr(0, line.find('#')));
        std::string keyIdText;
        std::string digits;
        std::string rest;
        if (!(words >> keyIdText)) {
            continue;
        }
        words >> digits;
        const auto keyId = ParseNumber<std::uint32_t>(keyIdText, 10);
        const auto secret = ParseSecret(digits);
        if (!keyId || !secret || words >> rest) {
            throw std::runtime_error("the key file has a wrong line: " + std::to_string(number));
        }
        if (ring.Find(*keyId) != nullptr) {
            throw std::runtime_error("the key file has a key twice: " + std::to_string(*keyId));
        }
        ring._keys.emplace_back(*keyId, *secret);
    }
    if (ring._keys.empty()) {
        throw std::runtime_error("the key file has no key");
    }
    return ring;
}

const Secret* KeyRing::Find(std::uint32_t keyId) const
{
    const auto found = std::ranges::find(_keys, keyId, &std::pair<std::uint32_t, Secret>::first);
    return found != _keys.end() ? &found->second : nullptr;
}

} // namespace FastTransport::Protocol
