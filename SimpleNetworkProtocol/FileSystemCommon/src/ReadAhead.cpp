#include "ReadAhead.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <sys/types.h>

#include "BlockSize.hpp"

namespace FastTransport::FileSystem {

bool ReadAhead::NoteRead(off_t offset, std::size_t size)
{
    // One that is not known to read in order yet leaves out no more than it reads.
    const off_t maxGap = _run >= MinRun ? CacheBlockSize : std::min(static_cast<off_t>(size), CacheBlockSize);
    const bool continues = offset >= _readEnd && offset - _readEnd <= maxGap;
    // The kernel sends the reads of its own read-ahead together, and they may
    // come in another order: only a jump past those is another place to read.
    constexpr off_t Jump = static_cast<off_t>(Min) * CacheBlockSize;
    const bool jumps = offset != 0 && std::abs(offset - _readEnd) > Jump;
    if (jumps) {
        _blocks = Min;
        _widenFrom = static_cast<std::size_t>(offset / CacheBlockSize) + Min;
    }
    if (offset == 0) {
        _run = MinRun;
    } else if (_run < MinRun || jumps) {
        _run = std::min(continues ? _run + size : size, MinRun);
    }
    _readEnd = offset + static_cast<off_t>(size);
    return offset == 0 || (continues && _run >= MinRun);
}

void ReadAhead::NoteReaderWaits(std::size_t blockIndex) noexcept
{
    if (blockIndex >= _widenFrom) {
        _blocks = std::min(2 * _blocks, _limit);
        _widenFrom = blockIndex + _blocks;
    }
}

void ReadAhead::NoteFetch(std::size_t blockIndex, clock::time_point now) noexcept
{
    if (!_watched) {
        _watched = blockIndex;
        _watchedSince = now;
        _arrived = 0;
    }
}

void ReadAhead::NoteArrival(std::size_t blockIndex, clock::time_point now) noexcept
{
    ++_arrived;
    if (_watched != blockIndex) {
        return;
    }
    _watched.reset();
    const auto time = std::max(now - _watchedSince, clock::duration(1));
    _leastTime = std::min(_leastTime, time);
    // Blocks per time, times the shortest time a block needs, is what the way holds. After a
    // lost packet a block takes three or four times as long, and the window must be able to
    // double then.
    constexpr double Times = 8;
    const double limit = Times * static_cast<double>(_arrived) * (static_cast<double>(_leastTime.count()) / static_cast<double>(time.count()));
    // One block that was lost several times says little: the best of the last ones.
    _limits.at(_nextLimit) = limit;
    _nextLimit = (_nextLimit + 1) % _limits.size();
    _limit = static_cast<std::size_t>(std::clamp(std::ranges::max(_limits), static_cast<double>(MaxUnmeasured), static_cast<double>(Max)));
    _blocks = std::min(_blocks, _limit);
}

} // namespace FastTransport::FileSystem
