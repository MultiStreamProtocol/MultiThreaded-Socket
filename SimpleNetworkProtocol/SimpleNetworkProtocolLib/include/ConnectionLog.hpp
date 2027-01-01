#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace FastTransport::Protocol {

class IStatistics;
class SpeedController;

// One line about a connection now and then, to see from the log of a running program
// what holds the data back (Settings::LogInterval). Send thread.
class ConnectionLog {
public:
    using clock = std::chrono::steady_clock;

    // Why no more is sent.
    enum class Wait : std::uint8_t {
        // Nothing: the next packets are made ready.
        Nothing,
        // The application has no more.
        Data,
        // It has no free packets either: all are on their way or in its hands.
        FreePackets,
        // The other side takes no more: it waits for a lost packet, or its application is slow.
        ReceiveWindow,
        // As much is on its way as the link holds (SpeedController::GetWindow).
        SendWindow,
        // The next packet is not due yet at the speed of the link.
        Pace,
    };

    // `value` is a time such as 10s. Nothing if it is no such time.
    [[nodiscard]] static std::optional<std::chrono::seconds> ParseInterval(std::string_view value);

    // From now on the connection waits for that.
    void Note(Wait wait, clock::time_point now);
    [[nodiscard]] bool IsDue(clock::duration interval, clock::time_point now) const { return now - _begin >= interval; }
    // What happened since the last call. Empty if nothing did. `outOfOrder` packets arrived
    // and wait for one before them.
    [[nodiscard]] std::string Take(const IStatistics& statistics, const SpeedController& controller, std::size_t outOfOrder, clock::time_point now);

private:
    static constexpr std::size_t Waits = 6;

    struct Counters { // NOLINT(altera-struct-pack-align)
        std::uint64_t sent = 0;
        std::uint64_t lost = 0;
        std::uint64_t received = 0;
        std::uint64_t bytes = 0;
        std::uint64_t duplicate = 0;
        std::uint64_t overflow = 0;
    };

    clock::time_point _begin = clock::now();
    clock::time_point _since = _begin;
    Wait _wait = Wait::Data;
    std::array<clock::duration, Waits> _times {};
    Counters _last;
};

} // namespace FastTransport::Protocol
