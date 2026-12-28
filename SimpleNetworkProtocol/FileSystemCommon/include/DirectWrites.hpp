#pragma once

#include <ctime>
#include <mutex>
#include <sys/stat.h>
#include <sys/types.h>

#include "NativeFile.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::FileSystem {

// Large writes to one open file that go from the packets to the disk, not through the
// kernel's page cache (O_DIRECT): a copy less, and the file does not fill the memory.
// The disk is waited for, so several of them should run at the same time. They must not
// overlap. Any thread.
class DirectWrites {
public:
    DirectWrites() = default;
    DirectWrites(const DirectWrites&) = delete;
    DirectWrites(DirectWrites&&) = delete;
    DirectWrites& operator=(const DirectWrites&) = delete;
    DirectWrites& operator=(DirectWrites&&) = delete;
    ~DirectWrites();

    // Whether the disk takes such a write: whole pages of the file, and no piece of the
    // data with a part of one.
    [[nodiscard]] static bool Fits(const Protocol::PayloadParts& data, off_t offset);
    // Through the page cache if the file system wants it so. Returns 0 or an errno.
    [[nodiscard]] int Write(const NativeFile& file, const Protocol::PayloadParts& data, off_t offset);
    // Ends a write: gives the file the time of the latest one that has ended, if `mtime`
    // is not 0, and reads its attributes. Their mtime is one the file was given, not what
    // the kernel noted for a write that still runs. Returns 0 or an errno.
    [[nodiscard]] int Finish(const NativeFile& file, const timespec& mtime, struct stat& status);

private:
    static constexpr int NotOpened = -1;
    static constexpr int Unusable = -2;

    [[nodiscard]] int GetDescriptor(const NativeFile& file);

    std::mutex _mutex;
    // Under _mutex: the same open file once more, with O_DIRECT.
    int _descriptor = NotOpened;
    timespec _latest {};
};

} // namespace FastTransport::FileSystem
