#pragma once

#include <cstddef>
#include <sys/types.h>

namespace FastTransport::FileSystem {

// How the client reads a file: in order or not, and how far ahead of the reader
// its blocks are fetched. Belongs to the file's BlockCache.
class ReadAhead {
public:
    // In blocks.
    static constexpr std::size_t Min = 32;
    static constexpr std::size_t Max = 192;

    // A read of [offset, offset + size) reached the cache. Returns whether it
    // continues the previous one (at most a block further on, or at the start
    // of the file): the reader goes through the file in order, so reading
    // ahead pays off. A read run again after its block arrived does not count.
    bool NoteRead(off_t offset, std::size_t size);
    // The reader waits for `blockIndex`, which is being fetched. Doubles at most
    // once in as many blocks as were read ahead: the kernel sends many reads at
    // once, and all of them wait.
    void NoteReaderWaits(std::size_t blockIndex) noexcept;
    // How many blocks to fetch ahead of a sequential reader. Starts small,
    // doubles when the reader catches up with the fetches, so that a longer round
    // trip gets more blocks on their way, and starts again when the reader jumps.
    [[nodiscard]] std::size_t GetBlocks() const noexcept { return _blocks; }

private:
    // Where the last read ended.
    off_t _readEnd = 0;
    std::size_t _blocks = Min;
    // The first block whose wait widens it.
    std::size_t _widenFrom = Min;
};

} // namespace FastTransport::FileSystem
