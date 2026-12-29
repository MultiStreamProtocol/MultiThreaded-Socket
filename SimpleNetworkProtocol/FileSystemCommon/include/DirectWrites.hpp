#pragma once

#include <atomic>
#include <cstdint>
#include <ctime>
#include <mutex>
#include <sys/stat.h>
#include <sys/types.h>

#include "NativeFile.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::FileSystem {

// Large writes to one open file that go to the disk at once and do not stay in the kernel's
// page cache. Where the file system can, they go there from the packets (O_DIRECT): a copy
// less. Otherwise through the page cache, whose pages are written and dropped after each.
// The disk is waited for, so several of them should run at the same time. They must not
// overlap. Any thread.
class DirectWrites {
public:
    // Writes to a file opened with O_DIRECT. Returns 0 or an errno.
    using WriteToDisk = int (*)(int file, const Protocol::PayloadParts& data, off_t offset);

    DirectWrites();
    // For tests.
    explicit DirectWrites(WriteToDisk writeToDisk);
    DirectWrites(const DirectWrites&) = delete;
    DirectWrites(DirectWrites&&) = delete;
    DirectWrites& operator=(const DirectWrites&) = delete;
    DirectWrites& operator=(DirectWrites&&) = delete;
    ~DirectWrites();

    // Whether the disk takes such a write: whole pages of the file, and no piece of the
    // data with a part of one.
    [[nodiscard]] static bool Fits(const Protocol::PayloadParts& data, off_t offset);
    // Whether the file system copies an O_DIRECT write into a buffer of its own, for the
    // checksum: then the page cache is faster. `type` is that of statfs(2), `flags` are
    // those of FS_IOC_GETFLAGS.
    [[nodiscard]] static bool CopiesDirectWrites(std::uint64_t type, unsigned int flags);
    // Returns 0 or an errno, which may be that of an earlier write to the file.
    [[nodiscard]] int Write(const NativeFile& file, const Protocol::PayloadParts& data, off_t offset);
    // Ends a write: gives the file the time of the latest one that has ended, if `mtime`
    // is not 0, and reads its attributes. Their mtime is one the file was given, not what
    // the kernel noted for a write that still runs. Returns 0 or an errno.
    [[nodiscard]] int Finish(const NativeFile& file, const timespec& mtime, struct stat& status);

private:
    static constexpr int NotOpened = -1;
    static constexpr int Unusable = -2;

    [[nodiscard]] int GetDescriptor(const NativeFile& file);

    WriteToDisk _writeToDisk;
    // The file system does not take them: it is not asked again.
    std::atomic<bool> _isRefused { false };
    std::mutex _mutex;
    // Under _mutex: the same open file once more, with O_DIRECT.
    int _descriptor = NotOpened;
    timespec _latest {};
};

} // namespace FastTransport::FileSystem
