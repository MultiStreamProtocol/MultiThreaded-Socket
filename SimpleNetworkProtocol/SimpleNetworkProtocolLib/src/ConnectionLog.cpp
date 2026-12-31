#include "ConnectionLog.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <format>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include "IStatistics.hpp"
#include "SpeedController.hpp"

namespace FastTransport::Protocol {

namespace {
    using Seconds = std::chrono::duration<double>;

    double ToMilliseconds(ConnectionLog::clock::duration time)
    {
        return std::chrono::duration<double, std::milli>(time).count();
    }
} // namespace

std::optional<std::chrono::seconds> ConnectionLog::ParseInterval(std::string_view value)
{
    constexpr std::uint32_t Longest = 86400;
    std::uint32_t seconds = 0;
    const char* const end = value.data() + value.size(); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    const auto [rest, error] = std::from_chars(value.data(), end, seconds); // NOLINT(bugprone-suspicious-stringview-data-usage)
    if (error != std::errc {} || std::string_view(rest, end) != "s" || seconds == 0 || seconds > Longest) {
        return std::nullopt;
    }
    return std::chrono::seconds(seconds);
}

void ConnectionLog::Note(Wait wait, clock::time_point now)
{
    _times.at(static_cast<std::size_t>(_wait)) += now - _since;
    _since = now;
    _wait = wait;
}

std::string ConnectionLog::Take(const IStatistics& statistics, const SpeedController& controller, std::size_t outOfOrder, clock::time_point now)
{
    Note(_wait, now);
    const auto times = std::exchange(_times, {});
    const double time = std::max(Seconds(now - std::exchange(_begin, now)).count(), 1e-6);

    const Counters counters { .sent = statistics.GetSendPackets(), .lost = statistics.GetLostPackets(), .received = statistics.GetReceivedPackets(), .bytes = statistics.GetReceivedBytes(), .duplicate = statistics.GetDuplicatePackets(), .overflow = statistics.GetOverflowPackets() };
    const Counters last = std::exchange(_last, counters);
    const std::uint64_t sent = counters.sent - last.sent;
    const std::uint64_t lost = counters.lost - last.lost;
    const std::uint64_t received = counters.received - last.received;
    if (sent == 0 && lost == 0 && received == 0 && controller.GetInFlight() == 0) {
        return {};
    }

    const auto share = [&](Wait wait) {
        return 100 * Seconds(times.at(static_cast<std::size_t>(wait))).count() / time;
    };
    return std::format("sent {:.0f} packets/s, lost {:.1f} %, rtt {:.1f} ms (least {:.1f}), {} at {:.0f} packets/s, {} of {} on their way; "
                       "waited for data {:.0f} %, free packets {:.0f} %, receive window {:.0f} %, send window {:.0f} %, pace {:.0f} %; "
                       "received {:.0f} packets/s, {} new bytes, {} twice, {} refused, {} out of order",
        static_cast<double>(sent) / time, sent == 0 ? 0.0 : 100 * static_cast<double>(lost) / static_cast<double>(sent),
        ToMilliseconds(controller.GetSmoothRtt()), ToMilliseconds(controller.GetMinRtt()), controller.GetPhaseName(), controller.GetSpeed(), controller.GetInFlight(), controller.GetWindow(),
        share(Wait::Data), share(Wait::FreePackets), share(Wait::ReceiveWindow), share(Wait::SendWindow), share(Wait::Pace),
        static_cast<double>(received) / time, counters.bytes - last.bytes, counters.duplicate - last.duplicate, counters.overflow - last.overflow, outOfOrder);
}

} // namespace FastTransport::Protocol
