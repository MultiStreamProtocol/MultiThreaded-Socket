#include "ReplayWindow.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>

namespace FastTransport::Protocol {

ReplayWindow::ReplayWindow()
    : _seen(Size)
{
}

bool ReplayWindow::Accept(std::uint64_t first, std::uint64_t count)
{
    if (count == 0 || count > Size || first > std::numeric_limits<std::uint64_t>::max() - count) {
        return false;
    }
    const std::uint64_t end = first + count;
    if (_end > Size && first < _end - Size) {
        return false;
    }
    for (std::uint64_t number = first; number < std::min(end, _end); ++number) {
        if (At(number)) {
            return false;
        }
    }
    if (end > _end) {
        // Their places still have what was a whole window before.
        if (end - _end >= Size) {
            _seen.assign(Size, false);
        } else {
            for (std::uint64_t number = _end; number < end; ++number) {
                At(number) = false;
            }
        }
        _end = end;
    }
    for (std::uint64_t number = first; number < end; ++number) {
        At(number) = true;
    }
    return true;
}

} // namespace FastTransport::Protocol
