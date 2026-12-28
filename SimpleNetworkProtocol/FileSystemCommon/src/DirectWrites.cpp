#include "DirectWrites.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <ctime>
#include <fcntl.h>
#include <mutex>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

#include "NativeFile.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::FileSystem {

namespace {
    constexpr std::size_t Page = 4096;

    std::pair<time_t, long> ToPair(const timespec& time) { return { time.tv_sec, time.tv_nsec }; } // NOLINT(google-runtime-int): as in timespec
} // namespace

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

int DirectWrites::GetDescriptor(const NativeFile& file)
{
    const std::scoped_lock lock(_mutex);
    if (_descriptor == NotOpened) {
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
    if (const int descriptor = GetDescriptor(file); descriptor >= 0 && NativeFile::Write(descriptor, data, offset) == 0) {
        return 0;
    }
    // Also after an error: the file system may want other sizes, or have written a part.
    return file.Write(data, offset);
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
