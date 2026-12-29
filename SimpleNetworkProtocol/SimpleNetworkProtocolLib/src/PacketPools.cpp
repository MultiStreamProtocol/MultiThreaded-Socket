#include "PacketPools.hpp"

#include <charconv>
#include <cstdint>
#include <optional>
#include <string_view>
#include <system_error>

namespace FastTransport::Protocol {

std::optional<std::uint64_t> PacketPools::ParseMemory(std::string_view value)
{
    constexpr std::uint64_t Most = 64ULL << 30U;
    std::uint64_t number = 0;
    const char* const end = value.data() + value.size(); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    const auto [rest, error] = std::from_chars(value.data(), end, number); // NOLINT(bugprone-suspicious-stringview-data-usage)
    const std::string_view unit(rest, end);
    if (error != std::errc {} || (unit != "M" && unit != "G")) {
        return std::nullopt;
    }
    const unsigned shift = unit == "M" ? 20U : 30U;
    if (number > (Most >> shift) || (number << shift) < LeastMemory) {
        return std::nullopt;
    }
    return number << shift;
}

} // namespace FastTransport::Protocol
