#include "ReadAhead.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <optional>
#include <sys/types.h>
#include <utility>

#include "BlockSize.hpp"

namespace FastTransport::FileSystem {

bool ReadAhead::NoteRead(off_t offset, std::size_t size)
{
    // One that is not known to read in order yet leaves out no more than it reads.
    const off_t maxGap = _run >= MinRun ? CacheBlockSize : std::min(static_cast<off_t>(size), CacheBlockSize);
    // The client does not see reads of what the kernel has.
    const off_t expected = _kernelWindow.Covers(_readEnd, offset) ? offset : _readEnd;
    const bool continues = offset >= expected && offset - expected <= maxGap;
    // The kernel sends the reads of its own read-ahead together, and they may
    // come in another order: only a jump past those is another place to read.
    constexpr off_t Jump = static_cast<off_t>(Min) * CacheBlockSize;
    const bool jumps = offset != 0 && std::abs(offset - expected) > Jump;
    if (!continues && std::abs(offset - expected) > KernelWindow::Lead) {
        _kernelWindow = {};
    }
    if (jumps) {
        _blocks = Min;
        _begin = static_cast<std::size_t>(offset / CacheBlockSize);
        _waitsFor.reset();
        _arrivedSinceWider = 0;
        _widened = false;
    }
    if (offset == 0) {
        _begin = 0;
        _run = MinRun;
    } else if (_run < MinRun || jumps) {
        _run = std::min(continues ? _run + size : size, MinRun);
    }
    _readEnd = offset + static_cast<off_t>(size);
    return offset == 0 || (continues && _run >= MinRun);
}

void ReadAhead::NoteReaderWaits(std::size_t blockIndex) noexcept
{
    _waitsFor = blockIndex;
    Widen();
}

void ReadAhead::Widen() noexcept
{
    if (!_waitsFor || *_waitsFor < _begin || _arrivedSinceWider < _blocks / WidenAfter) {
        return;
    }
    const std::size_t blocks = std::min({ 2 * _blocks, _limit, MaxGain * (*_waitsFor - _begin) });
    if (blocks > _blocks) {
        _blocks = blocks;
        _arrivedSinceWider = 0;
        _widened = true;
    }
}

std::optional<std::size_t> ReadAhead::TakeWidened() noexcept
{
    return std::exchange(_widened, false) ? _waitsFor : std::nullopt;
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
    ++_arrivedSinceWider;
    if (_waitsFor == blockIndex) {
        _waitsFor.reset();
    }
    Widen();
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
    constexpr double TimesFar = 4;
    const double held = static_cast<double>(_arrived) * (static_cast<double>(_leastTime.count()) / static_cast<double>(time.count()));
    const double limit = std::min(Times * held, std::max(TimesFar * held, static_cast<double>(MaxNear)));
    // One block that was lost several times says little: the best of the last ones.
    _limits.at(_nextLimit) = limit;
    _nextLimit = (_nextLimit + 1) % _limits.size();
    _limit = static_cast<std::size_t>(std::clamp(std::ranges::max(_limits), static_cast<double>(MaxUnmeasured), static_cast<double>(Max)));
    _blocks = std::min(_blocks, _limit);
}

} // namespace FastTransport::FileSystem
