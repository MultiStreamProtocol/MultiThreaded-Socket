#include "SendSignal.hpp"

#include <algorithm>
#include <mutex>
#include <stop_token>

namespace FastTransport::Protocol {

void SendSignal::Notify()
{
    {
        const std::scoped_lock lock(_mutex);
        _ready = true;
    }
    _condition.notify_all();
}

void SendSignal::NotifyAck()
{
    {
        const std::scoped_lock lock(_mutex);
        _ackReady = true;
        if (_waitsForInterval) {
            return;
        }
    }
    _condition.notify_all();
}

bool SendSignal::Wait(std::stop_token stop, clock::duration patience)
{
    std::unique_lock<Mutex> lock(_mutex);
    const auto now = clock::now();
    const auto end = now + patience;
    const auto intervalEnd = _ackTime + _ackInterval;
    bool woken = false;
    if (intervalEnd > now) {
        _waitsForInterval = true;
        woken = _condition.wait_until(lock, stop, std::min(intervalEnd, end), [this] { return _ready; });
        _waitsForInterval = false;
    }
    if (!woken && intervalEnd < end) {
        woken = _condition.wait_until(lock, stop, end, [this] { return _ready || _ackReady; });
    }
    if (_ackReady) {
        _ackReady = false;
        _ackTime = clock::now();
    }
    _ready = false;
    return woken;
}

} // namespace FastTransport::Protocol
