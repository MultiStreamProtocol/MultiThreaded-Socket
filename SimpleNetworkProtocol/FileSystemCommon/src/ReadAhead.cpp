#include "ReadAhead.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdlib>
#include <sys/types.h>

#include "BlockSize.hpp"

namespace FastTransport::FileSystem {

bool ReadAhead::NoteRead(off_t offset, std::size_t size)
{
    const bool sequential = offset == 0 || (offset >= _readEnd && offset - _readEnd <= CacheBlockSize);
    // The kernel sends the reads of its own read-ahead together, and they may
    // come in another order: only a jump past those is another place to read.
    constexpr off_t Jump = static_cast<off_t>(Min) * CacheBlockSize;
    if (!sequential && std::abs(offset - _readEnd) > Jump) {
        _blocks = Min;
        _widenFrom = static_cast<std::size_t>(offset / CacheBlockSize) + Min;
    }
    _readEnd = offset + static_cast<off_t>(size);
    return sequential;
}

void ReadAhead::NoteReaderWaits(std::size_t blockIndex) noexcept
{
    if (blockIndex >= _widenFrom) {
        _blocks = std::min(2 * _blocks, Max);
        _widenFrom = blockIndex + _blocks;
    }
}

} // namespace FastTransport::FileSystem
