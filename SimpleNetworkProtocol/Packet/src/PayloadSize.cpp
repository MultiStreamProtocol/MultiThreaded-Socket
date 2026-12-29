#include "PayloadSize.hpp"

#include <charconv>
#include <cstddef>
#include <optional>
#include <string_view>
#include <system_error>

namespace FastTransport::Protocol {

std::optional<std::size_t> ParsePayloadSize(std::string_view text)
{
    std::size_t factor = 1;
    if (text.ends_with('K')) {
        factor = 1024;
        text.remove_suffix(1);
    }
    std::size_t number = 0;
    const char* const end = text.data() + text.size(); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    const auto [rest, error] = std::from_chars(text.data(), end, number); // NOLINT(bugprone-suspicious-stringview-data-usage)
    if (error != std::errc {} || rest != end || number > LargestPayloadSize || number * factor < DefaultPayloadSize || number * factor > LargestPayloadSize) {
        return std::nullopt;
    }
    return number * factor;
}

} // namespace FastTransport::Protocol
