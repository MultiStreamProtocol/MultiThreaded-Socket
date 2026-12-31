#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string_view>

namespace FastTransport::Protocol {

// When messages are compressed before they are encrypted (--compression).
enum class Compression : std::uint8_t {
    Never,
    // While the other side gets the data slower than it can be compressed (CompressionRule).
    Auto,
    Always,
};

// Nothing if it is none of never, auto and always.
[[nodiscard]] std::optional<Compression> ParseCompression(std::string_view value);

// Compares how fast data reaches the other side with how fast `cores` compress it. On a
// slow link compression makes the data arrive sooner. On a fast one it would itself be the
// limit. What waits to be sent does not tell them apart: an application writes a file in one
// go, and a fast link with a long round trip has much on its way too.
//
// Any thread may use it.
class CompressionRule {
public:
    using Clock = std::chrono::steady_clock;

    explicit CompressionRule(double cores)
        : _cores(cores)
    {
    }

    // `delivered`: bytes that have reached the other side since the start, as they were sent.
    [[nodiscard]] bool IsWorthIt(Clock::time_point now, std::uint64_t delivered);
    // A message was sealed: from `plain` bytes to `sealed`, in `time` if it was compressed.
    void Note(std::size_t plain, std::size_t sealed, std::optional<Clock::duration> time);

private:
    static constexpr std::chrono::milliseconds Window { 20 };
    // Of what the cores can do. Once compression is the limit it has to stop, and it must not
    // begin again at once.
    static constexpr double MostToBegin = 0.5;
    static constexpr double MostToGoOn = 0.7;
    // How much a new message counts in an average.
    static constexpr double Weight = 0.05;

    double _cores;
    std::mutex _mutex;
    // Under _mutex.
    bool _isWorthIt = true;
    Clock::time_point _windowStart;
    std::uint64_t _deliveredBefore = 0;
    double _ratio = 1.0; // of plain bytes to sealed ones
    double _bytesPerSecond = 500e6; // that one core compresses; at first a guess
};

} // namespace FastTransport::Protocol
