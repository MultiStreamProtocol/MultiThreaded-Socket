#include "FreePackets.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <functional>
#include <mutex>
#include <stop_token>
#include <utility>

#include "IPacket.hpp"

namespace FastTransport::Protocol {

void FreePackets::GiveBack(IPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    if (packets.empty()) {
        return;
    }
    {
        const std::scoped_lock lock(_mutex);
        packets.splice(std::move(_packets));
        _packets.swap(packets);
    }
    _condition.notify_all();
}

FreePackets::Taken FreePackets::TakeLocked(std::size_t count)
{
    Taken taken;
    taken.packets = _packets.TryGenerate(count);
    _unused = std::min(_unused, _packets.size());
    if (taken.packets.size() < count) {
        taken.released = _released.TryGenerate(count - taken.packets.size());
    }
    return taken;
}

IPacket::List FreePackets::Claim(Taken&& taken) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    for (auto& packet : taken.released) {
        packet->ClaimMemory();
    }
    taken.packets.splice(std::move(taken.released));
    return std::move(taken.packets);
}

IPacket::List FreePackets::Take(std::size_t count)
{
    std::unique_lock lock(_mutex);
    auto taken = TakeLocked(count);
    lock.unlock();
    return Claim(std::move(taken));
}

IPacket::List FreePackets::TakeAll()
{
    std::unique_lock lock(_mutex);
    auto taken = TakeLocked(_packets.size() + _released.size());
    lock.unlock();
    return Claim(std::move(taken));
}

bool FreePackets::Wait(const std::stop_token& stop, const std::function<bool()>& giveUp)
{
    const auto hasPackets = [this] { return !_packets.empty() || !_released.empty(); };
    std::unique_lock lock(_mutex);
    _condition.wait(lock, stop, [&] { return hasPackets() || giveUp(); });
    return hasPackets();
}

IPacket::List FreePackets::WaitAndTake(const std::stop_token& stop, std::size_t least, std::size_t most, std::size_t leave, std::chrono::milliseconds patience)
{
    std::unique_lock lock(_mutex);
    if (!_condition.wait_for(lock, stop, patience, [&] { return _packets.size() + _released.size() >= least + leave; })) {
        return {};
    }
    auto taken = TakeLocked(std::min(most, _packets.size() + _released.size() - leave));
    lock.unlock();
    return Claim(std::move(taken));
}

std::size_t FreePackets::Count() const
{
    const std::scoped_lock lock(_mutex);
    return _packets.size() + _released.size();
}

void FreePackets::ReleaseUnused(Clock::time_point now)
{
    IPacket::List unused;
    {
        const std::scoped_lock lock(_mutex);
        if (_since == Clock::time_point::min()) {
            _since = now;
            _unused = _packets.size();
        } else if (now - _since >= Unused) {
            const std::size_t kept = _packets.empty() ? 0 : KeptBytes / _packets.front()->GetCapacity();
            _toRelease = _unused - std::min(_unused, kept);
            _since = now;
            _unused = _packets.size();
        }
        _toRelease = std::min(_toRelease, _unused);
        if (_toRelease == 0) {
            return;
        }
        unused = _packets.TakeBack(std::min(_toRelease, std::max<std::size_t>(ReleasedBytes / _packets.front()->GetCapacity(), IPacket::List::ChunkSize)));
        if (unused.empty()) {
            _toRelease = 0;
            return;
        }
        _toRelease -= unused.size();
        _unused -= unused.size();
    }
    for (auto& packet : unused) {
        packet->ReleaseMemory();
    }
    {
        const std::scoped_lock lock(_mutex);
        _released.splice(std::move(unused));
    }
    // Who looked meanwhile may have found too few.
    _condition.notify_all();
}

} // namespace FastTransport::Protocol
