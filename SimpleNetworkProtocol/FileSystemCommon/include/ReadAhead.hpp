#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <optional>
#include <sys/types.h>

namespace FastTransport::FileSystem {

// How the client reads a file: in order or not, and how far ahead of the reader
// its blocks are fetched. Belongs to the file's BlockCache.
class ReadAhead {
public:
    using clock = std::chrono::steady_clock;

    // In blocks.
    static constexpr std::size_t Min = 32;
    static constexpr std::size_t Max = 2048;
    // It grows up to that without a measurement, and further only as far as the way to the
    // server holds: what was asked for still comes when the reader has stopped, and
    // everything else waits behind it.
    static constexpr std::size_t MaxUnmeasured = 192;
    // So many are asked for together: one at a time, each request would wake every thread
    // on its way, on both sides.
    static constexpr std::size_t Step = 8;
    // Bytes read in order somewhere in the file before it counts as reading in order:
    // a few small reads side by side are no reason to fetch megabytes.
    static constexpr std::size_t MinRun = 32UL * 1024;

    // A read of [offset, offset + size) reached the cache. Returns whether the
    // reader goes through the file in order, so that reading ahead pays off: it began
    // at the start of the file or has read MinRun, and this read continues the previous
    // one, at most a block further on. A read run again after its block arrived does
    // not count.
    bool NoteRead(off_t offset, std::size_t size);
    // The reader waits for `blockIndex`, which is being fetched. Doubles at most
    // once in as many blocks as were read ahead: the kernel sends many reads at
    // once, and all of them wait.
    void NoteReaderWaits(std::size_t blockIndex) noexcept;
    // A block was asked for, and came or failed. One at a time is watched: how long it took
    // and how many came meanwhile.
    void NoteFetch(std::size_t blockIndex, clock::time_point now) noexcept;
    void NoteArrival(std::size_t blockIndex, clock::time_point now) noexcept;
    // How many blocks to fetch ahead of a sequential reader. Starts small,
    // doubles when the reader catches up with the fetches, so that a longer round
    // trip gets more blocks on their way, and starts again when the reader jumps.
    [[nodiscard]] std::size_t GetBlocks() const noexcept { return _blocks; }

private:
    // Where the last read ended.
    off_t _readEnd = 0;
    // Read in order since the last jump, up to MinRun.
    std::size_t _run = 0;
    std::size_t _blocks = Min;
    // The first block whose wait widens it.
    std::size_t _widenFrom = Min;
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
