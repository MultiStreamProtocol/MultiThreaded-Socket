#include "DirectWrites.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <linux/fs.h>
#include <linux/magic.h>
#include <mutex>
#include <string>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/vfs.h>
#include <unistd.h>
#include <utility>

#include "NativeFile.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::FileSystem {

namespace {
    constexpr std::size_t Page = 4096;

    // Not in <linux/magic.h>.
    constexpr std::uint64_t ZfsMagic = 0x2FC12FC1;

    bool CopiesDirectWritesTo(int file)
    {
        struct statfs system {};
        if (fstatfs(file, &system) != 0) {
            return false;
        }
        unsigned int flags = 0;
        if (ioctl(file, FS_IOC_GETFLAGS, &flags) != 0) { // NOLINT(cppcoreguidelines-pro-type-vararg, hicpp-vararg)
            flags = 0;
        }
        return DirectWrites::CopiesDirectWrites(static_cast<std::uint64_t>(system.f_type), flags);
    }

    // Dropping the pages at once lets the next write use the same memory.
    int WriteAndDrop(const NativeFile& file, const Protocol::PayloadParts& data, off_t offset)
    {
        if (const int error = file.Write(data, offset); error != 0) {
            return error;
        }
        const auto size = static_cast<off_t>(data.Size());
        constexpr unsigned int WriteAndWait = SYNC_FILE_RANGE_WAIT_BEFORE | SYNC_FILE_RANGE_WRITE | SYNC_FILE_RANGE_WAIT_AFTER;
        // The kernel tells an error of the disk only once: fsync does not get it any more.
        if (sync_file_range(file.GetHandle(), offset, size, WriteAndWait) != 0) {
            return errno;
        }
        (void)posix_fadvise(file.GetHandle(), offset, size, POSIX_FADV_DONTNEED);
        return 0;
    }

    std::pair<time_t, long> ToPair(const timespec& time) { return { time.tv_sec, time.tv_nsec }; } // NOLINT(google-runtime-int): as in timespec
} // namespace

DirectWrites::DirectWrites()
    : DirectWrites(&NativeFile::Write)
{
}

DirectWrites::DirectWrites(WriteToDisk writeToDisk)
    : _writeToDisk(writeToDisk)
{
}

DirectWrites::~DirectWrites()
{
    if (_descriptor >= 0) {
        close(_descriptor);
    }
}

bool DirectWrites::Fits(const Protocol::PayloadParts& data, off_t offset)
{
    // A smaller one costs more to wait for than to copy.
    static constexpr std::size_t Least = 64UL * 1024;
    return data.Size() >= Least && offset % static_cast<off_t>(Page) == 0
        && std::ranges::all_of(data.Get(), [](const auto& part) { return part.size() % Page == 0; });
}

bool DirectWrites::CopiesDirectWrites(std::uint64_t type, unsigned int flags)
{
    // Files of btrfs without copy-on-write have no checksums.
    return type == ZfsMagic || (type == BTRFS_SUPER_MAGIC && (flags & static_cast<unsigned int>(FS_NOCOW_FL)) == 0);
}

int DirectWrites::GetDescriptor(const NativeFile& file)
{
    if (_isRefused) {
        return Unusable;
    }
    const std::scoped_lock lock(_mutex);
    if (_descriptor == NotOpened) {
        if (CopiesDirectWritesTo(file.GetHandle())) {
            _descriptor = Unusable;
            return _descriptor;
        }
        // The flag belongs to the open file, and its other users do not keep to pages.
        const std::string path = "/proc/self/fd/" + std::to_string(file.GetHandle());
        _descriptor = open(path.c_str(), O_WRONLY | O_DIRECT | O_CLOEXEC); // NOLINT(hicpp-vararg, cppcoreguidelines-pro-type-vararg, bugprone-signed-bitwise)
        if (_descriptor < 0) {
            _descriptor = Unusable;
        }
    }
    return _descriptor;
}

int DirectWrites::Write(const NativeFile& file, const Protocol::PayloadParts& data, off_t offset)
{
    ZoneScopedN("DirectWrites::Write");
    if (const int descriptor = GetDescriptor(file); descriptor >= 0) {
        const int error = _writeToDisk(descriptor, data, offset);
        if (error == 0) {
            return 0;
        }
        // It wants the memory or the file cut otherwise, and all writes come alike.
        if (error == EINVAL || error == EOPNOTSUPP) {
            _isRefused = true;
        }
    }
    // After an error too: a part may be written.
    return WriteAndDrop(file, data, offset);
}

int DirectWrites::Finish(const NativeFile& file, const timespec& mtime, struct stat& status)
{
    const std::scoped_lock lock(_mutex);
    bool isSet = false;
    if (mtime.tv_sec != 0) {
        _latest = std::max(_latest, mtime, [](const timespec& left, const timespec& right) { return ToPair(left) < ToPair(right); });
        const std::array<timespec, 2> times { timespec { .tv_sec = 0, .tv_nsec = UTIME_OMIT }, _latest };
        isSet = futimens(file.GetHandle(), times.data()) == 0;
    }
    if (fstat(file.GetHandle(), &status) != 0) {
        return errno;
    }
    // The file system may keep it less precisely.
    if (isSet && ToPair(status.st_mtim) > ToPair(_latest)) {
        status.st_mtim = _latest;
    }
    return 0;
}

} // namespace FastTransport::FileSystem
