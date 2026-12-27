#include "IncomingSyns.hpp"

#include <cstddef>
#include <mutex>
#include <optional>
#include <stop_token>
#include <vector>

namespace FastTransport::Protocol {

void IncomingSyns::Add(const IncomingSyn& syn, clock::time_point now)
{
    {
        const std::scoped_lock lock(_mutex);
        RemoveExpired(now);
        // Another instance at the address: that program was started anew. The same
        // connection: a repeat.
        std::erase_if(_syns, [&syn](const HeardSyn& known) {
            return known.syn.address == syn.address && (known.syn.instance != syn.instance || known.syn.peer == syn.peer);
        });
        if (_syns.size() >= MaxCount) {
            _syns.erase(_syns.begin());
        }
        _syns.push_back({ .syn = syn, .heard = now });
    }
    _condition.notify_all();
}

bool IncomingSyns::Wait(std::stop_token stop)
{
    std::unique_lock<std::mutex> lock(_mutex);
    return _condition.wait(lock, stop, [this] {
        RemoveExpired(clock::now());
        return !_syns.empty();
    });
}

std::optional<IncomingSyn> IncomingSyns::Take(clock::time_point now)
{
    const std::scoped_lock lock(_mutex);
    RemoveExpired(now);
    if (_syns.empty()) {
        return std::nullopt;
    }
    std::optional<IncomingSyn> latest = _syns.back().syn;
    _syns.pop_back();
    return latest;
}

std::size_t IncomingSyns::GetCount() const
{
    const std::scoped_lock lock(_mutex);
    return _syns.size();
}

void IncomingSyns::RemoveExpired(clock::time_point now)
{
    std::erase_if(_syns, [now](const HeardSyn& known) { return now - known.heard >= Lifetime; });
}

} // namespace FastTransport::Protocol
