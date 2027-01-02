#include "ReceiveDrops.hpp"

#include <cstddef>
#include <cstdint>
#include <format>
#include <optional>
#include <string>
#include <utility>

namespace FastTransport::Protocol {

bool ReceiveDrops::IsDue(clock::time_point now)
{
    if (_checked.has_value() && now - *_checked < CheckInterval) {
        return false;
    }
    _checked = now;
    return true;
}

void ReceiveDrops::Note(std::size_t socket, std::uint32_t dropped)
{
    if (socket >= _last.size()) {
        _last.resize(socket + 1);
    }
    _notLogged += static_cast<std::uint32_t>(dropped - std::exchange(_last[socket], dropped));
}

std::optional<std::string> ReceiveDrops::Take(clock::time_point now)
{
    if (_notLogged == 0 || (_logged.has_value() && now - *_logged < LogInterval)) {
        return std::nullopt;
    }
    _logged = now;
    return std::format("this computer dropped {} received packets or more, because the receive buffer of a socket was full: they look like loss on the network; see SimpleNetworkProtocol/sysctl.conf", std::exchange(_notLogged, 0));
}

} // namespace FastTransport::Protocol
