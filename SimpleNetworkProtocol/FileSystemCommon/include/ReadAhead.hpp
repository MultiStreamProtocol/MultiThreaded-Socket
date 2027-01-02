#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <optional>
#include <sys/types.h>

#include "KernelWindow.hpp"

namespace FastTransport::FileSystem {

// How the client reads a file: in order or not, and how far ahead of the reader
// its blocks are fetched. Belongs to the file's BlockCache.
class ReadAhead {
public:
    using clock = std::chrono::steady_clock;

    // In blocks.
    static constexpr std::size_t Min = 32;
    static constexpr std::size_t Max = 4096;
    // Further than that only as far as a few round trips need: a reader that waits for a packet
    // lost twice needs them, and more made reads slower. Without more memory than by default
    // it is also the most for all files together (ClientSettings::GetMaxFetches).
    static constexpr std::size_t MaxNear = 2048;
    // It grows up to that without a measurement, and further only as far as the way to the
    // server holds: what was asked for still comes when the reader has stopped, and
    // everything else waits behind it.
    static constexpr std::size_t MaxUnmeasured = 192;
    // So many are asked for together: one at a time, each request would wake every thread
    // on its way, on both sides.
    static constexpr std::size_t Step = 8;
    // Doubles when one in so many of them came. The server may send up to 2.89 times as much
    // with each round trip (SpeedController), and must not run out of requests meanwhile.
    static constexpr std::size_t WidenAfter = 4;
    // At most so many times what the reader has got to: one that needs only the beginning of
    // a file may wait there for a lost packet too.
    static constexpr std::size_t MaxGain = 8;
    // Bytes read in order somewhere in the file before it counts as reading in order:
    // a few small reads side by side are no reason to fetch megabytes.
    static constexpr std::size_t MinRun = 32UL * 1024;

    // A read of [offset, offset + size) reached the cache. Returns whether the
    // reader goes through the file in order, so that reading ahead pays off: it began
    // at the start of the file or has read MinRun, and this read continues the previous
    // one, at most a block further on. A read run again after its block arrived does
    // not count.
    bool NoteRead(off_t offset, std::size_t size);
    // The reader waits for `blockIndex`, which is being fetched.
    void NoteReaderWaits(std::size_t blockIndex) noexcept;
    // A block was asked for, and came or failed. One at a time is watched: how long it took
    // and how many came meanwhile.
    void NoteFetch(std::size_t blockIndex, clock::time_point now) noexcept;
    void NoteArrival(std::size_t blockIndex, clock::time_point now) noexcept;
    // The block the reader waits for, if more are to be fetched since the last call. A lost
    // packet holds the reader for one or more round trips: without this nothing would be
    // asked for meanwhile, and the link would be idle.
    [[nodiscard]] std::optional<std::size_t> TakeWidened() noexcept;
    // How many blocks to fetch ahead of a sequential reader. Starts small,
    // doubles when WidenAfter of them came and the reader still waits, so that a longer
    // round trip gets more blocks on their way, and starts again when the reader jumps.
    [[nodiscard]] std::size_t GetBlocks() const noexcept { return _blocks; }
    // What the kernel has of the file before the application asks for it.
    [[nodiscard]] KernelWindow& GetKernelWindow() noexcept { return _kernelWindow; }

private:
    void Widen() noexcept;

    // Where the last read ended.
    off_t _readEnd = 0;
    KernelWindow _kernelWindow;
    // Read in order since the last jump, up to MinRun.
    std::size_t _run = 0;
    std::size_t _blocks = Min;
    // The block where the reader began.
    std::size_t _begin = 0;
    // The last block the reader was seen waiting for, until it comes.
    std::optional<std::size_t> _waitsFor;
    // How many blocks came since it was widened.
    std::size_t _arrivedSinceWider = 0;
    bool _widened = false;
    // What the way to the server allows.
    std::size_t _limit = MaxUnmeasured;
    std::array<double, 6> _limits {};
    std::size_t _nextLimit = 0;

    // The block that is watched, since when, and how many came since.
    std::optional<std::size_t> _watched;
    clock::time_point _watchedSince;
    std::size_t _arrived = 0;
    clock::duration _leastTime = clock::duration::max();
};

} // namespace FastTransport::FileSystem
