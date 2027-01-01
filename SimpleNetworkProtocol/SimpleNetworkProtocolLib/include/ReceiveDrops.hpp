#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace FastTransport::Protocol {

// Tells when to log that the kernel dropped packets because the receive buffer of a socket
// was full. To the connection they look like loss on the network. Used by one thread.
class ReceiveDrops {
public:
    using clock = std::chrono::steady_clock;

    static constexpr std::chrono::seconds CheckInterval { 1 };
    // While packets are dropped all the time, a line comes that often.
    static constexpr std::chrono::seconds LogInterval { 10 };

    // Whether to look at the sockets again. True at most once in CheckInterval.
    [[nodiscard]] bool IsDue(clock::time_point now);
    // `dropped`: what the kernel has counted for this socket since its start. It begins at 0
    // again after the largest number.
    void Note(std::size_t socket, std::uint32_t dropped);
    // After Note for each socket: what to log.
    [[nodiscard]] std::optional<std::string> Take(clock::time_point now);

private:
    std::vector<std::uint32_t> _last;
    std::uint64_t _notLogged = 0;
    std::optional<clock::time_point> _checked;
    std::optional<clock::time_point> _logged;
};

} // namespace FastTransport::Protocol
