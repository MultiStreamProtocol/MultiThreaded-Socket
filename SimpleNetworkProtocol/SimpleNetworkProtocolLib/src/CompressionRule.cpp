#include "CompressionRule.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string_view>

namespace FastTransport::Protocol {

std::optional<Compression> ParseCompression(std::string_view value)
{
    if (value == "never") {
        return Compression::Never;
    }
    if (value == "auto") {
        return Compression::Auto;
    }
    if (value == "always") {
        return Compression::Always;
    }
    return std::nullopt;
}

bool CompressionRule::IsWorthIt(Clock::time_point now, std::uint64_t delivered)
{
    const std::scoped_lock lock(_mutex);
    if (_windowStart == Clock::time_point()) {
        _windowStart = now;
        _deliveredBefore = delivered;
    }
    if (const auto passed = now - _windowStart; passed >= Window) {
        // Another thread may have counted a little more before.
        const auto bytes = static_cast<double>(delivered - std::min(delivered, _deliveredBefore));
        const double speed = bytes * _ratio / std::chrono::duration<double>(passed).count();
        _isWorthIt = speed < _bytesPerSecond * _cores * (_isWorthIt ? MostToGoOn : MostToBegin);
        _windowStart = now;
        _deliveredBefore = std::max(delivered, _deliveredBefore);
    }
    return _isWorthIt;
}

void CompressionRule::Note(std::size_t plain, std::size_t sealed, std::optional<Clock::duration> time)
{
    // Small ones say little of either.
    if (plain < 4096 || sealed == 0) {
        return;
    }
    const std::scoped_lock lock(_mutex);
    _ratio += Weight * ((static_cast<double>(plain) / static_cast<double>(sealed)) - _ratio);
    if (time && *time > Clock::duration::zero()) {
        _bytesPerSecond += Weight * ((static_cast<double>(plain) / std::chrono::duration<double>(*time).count()) - _bytesPerSecond);
    }
}

} // namespace FastTransport::Protocol
