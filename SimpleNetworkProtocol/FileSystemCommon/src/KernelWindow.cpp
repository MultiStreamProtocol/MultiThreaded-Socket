#include "KernelWindow.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

#include "BlockSize.hpp"

namespace FastTransport::FileSystem {

void KernelWindow::NoteReader(off_t offset, std::size_t size) noexcept
{
    const off_t end = offset + static_cast<off_t>(size);
    if (offset == 0 || !_from) {
        _from = offset;
    }
    _reader = end;
    // It is faster than what reads ahead, or somewhere else.
    if (end > _end || offset == 0 || offset < _end - Size - Part) {
        _end = (end + Lead + CacheBlockSize - 1) / CacheBlockSize * CacheBlockSize;
        _limit = 0;
        _begun = false;
    }
    _limit = std::max(_limit, end + std::min(Size, MaxGain * (end - *_from)));
}

std::optional<std::pair<off_t, off_t>> KernelWindow::TakeNext(std::uintmax_t fileSize) noexcept
{
    if (!_from || _reader - *_from < MinRun) {
        return std::nullopt;
    }
    const auto size = static_cast<off_t>(fileSize);
    if (_end >= size || (!_begun && size - _end < MinRest)) {
        return std::nullopt;
    }
    const off_t end = std::min(size, ((_end / Part) + 1) * Part);
    if (end > _limit) {
        return std::nullopt;
    }
    _begun = true;
    static const off_t page = sysconf(_SC_PAGESIZE);
    const off_t begin = _end % Part == 0 ? std::min(_end + page, end) : _end;
    _end = end;
    return std::pair(begin, end);
}

} // namespace FastTransport::FileSystem
