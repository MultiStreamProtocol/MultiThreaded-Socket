#include "SendErrors.hpp"

#include <mutex>

namespace FastTransport::Protocol {

bool SendErrors::OnError(clock::time_point now)
{
    const std::scoped_lock lock(_mutex);
    _lastError = now;
    return !_failing.exchange(true);
}

bool SendErrors::OnSent(clock::time_point now)
{
    // Called for each batch: no lock as long as all is well.
    if (!_failing) {
        return false;
    }

    const std::scoped_lock lock(_mutex);
    if (!_failing || now - _lastError < Calm) {
        return false;
    }
    _failing = false;
    return true;
}

} // namespace FastTransport::Protocol
