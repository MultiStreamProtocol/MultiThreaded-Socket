#include "OwnChanges.hpp"

#include <array>
#include <cstdint>
#include <filesystem>
#include <iterator>
#include <mutex>
#include <sys/eventfd.h>
#include <unistd.h>

namespace FastTransport::FileSystem {

OwnChanges::OwnChanges()
    : _drainFd(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC))
{
}

OwnChanges::~OwnChanges()
{
    if (_drainFd >= 0) {
        close(_drainFd);
    }
}

void OwnChanges::Begin(const std::filesystem::path& path)
{
    const std::scoped_lock lock(_mutex);
    _paths[path.lexically_normal().string()] = Unfinished;
}

void OwnChanges::Add(const std::filesystem::path& path)
{
    {
        const std::scoped_lock lock(_mutex);
        _paths[path.lexically_normal().string()] = ++_sequence;
    }
    // One wakeup per pass: StartPass clears the flag before it takes the
    // sequence, so an Add it misses requests the next pass.
    if (!_drainRequested.exchange(true) && _drainFd >= 0) {
        const std::uint64_t one = 1;
        [[maybe_unused]] const ssize_t written = write(_drainFd, &one, sizeof(one));
    }
}

bool OwnChanges::IsOwnChange(const std::filesystem::path& path) const
{
    const std::scoped_lock lock(_mutex);
    return _paths.contains(path.lexically_normal().string());
}

std::uint64_t OwnChanges::StartPass()
{
    if (_drainFd >= 0) {
        std::uint64_t count = 0;
        [[maybe_unused]] const ssize_t got = read(_drainFd, &count, sizeof(count));
    }
    _drainRequested = false;
    return _sequence.load();
}

void OwnChanges::ForgetUpTo(std::uint64_t sequence)
{
    const std::scoped_lock lock(_mutex);
    for (auto it = _paths.begin(); it != _paths.end();) {
        it = it->second <= sequence ? _paths.erase(it) : std::next(it);
    }
}

} // namespace FastTransport::FileSystem
