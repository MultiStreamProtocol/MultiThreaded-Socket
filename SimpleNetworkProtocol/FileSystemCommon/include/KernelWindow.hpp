#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <sys/types.h>
#include <utility>

namespace FastTransport::FileSystem {

// Which parts of a file the kernel reads ahead of an application that goes through it in
// order (KernelReadAhead). The client hears nothing of a read the kernel has the data for, so
// one page is left out of each part: the kernel asks for it when the application gets there.
// Belongs to the file's ReadAhead.
class KernelWindow {
public:
    // How far ahead of the application.
    static constexpr off_t Size = 16L * 1024 * 1024;
    // A multiple of it is where a page is left out.
    static constexpr off_t Part = 4L * 1024 * 1024;
    // The kernel's own read-ahead is that far already.
    static constexpr off_t Lead = 512L * 1024;
    // Read in order before it begins: one that looks only at the start of a file is no reason to
    // fetch megabytes.
    static constexpr off_t MinRun = 1024L * 1024;
    // At most so many times what was read so far.
    static constexpr off_t MaxGain = 8;
    // A file of which less is left is read as fast without.
    static constexpr off_t MinRest = Part;

    // An application that reads in order asks for [offset, offset + size).
    void NoteReader(off_t offset, std::size_t size) noexcept;
    // The next part to read now, as [begin, end) in a file of `fileSize`.
    [[nodiscard]] std::optional<std::pair<off_t, off_t>> TakeNext(std::uintmax_t fileSize) noexcept;
    // Whether a reader that was at `from` and is at `offset` now may have read what is between
    // without the client.
    [[nodiscard]] bool Covers(off_t from, off_t offset) const noexcept { return offset >= from && offset - from <= Part && offset <= _end; }

private:
    // Where the parts given so far end.
    off_t _end = 0;
    off_t _limit = 0;
    bool _begun = false;
    // Where the application began, and where it is.
    std::optional<off_t> _from;
    off_t _reader = 0;
};

} // namespace FastTransport::FileSystem
