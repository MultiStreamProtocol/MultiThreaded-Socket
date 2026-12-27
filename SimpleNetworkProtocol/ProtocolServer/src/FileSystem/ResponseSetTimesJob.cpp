#include "ResponseSetTimesJob.hpp"
#include <Tracy.hpp>

#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <stop_token>
#include <sys/stat.h>

#include "FileTree.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseSetTimesJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseSetTimesJob::ExecuteResponse(std::stop_token /*stop*/, Writer& /*writer*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseSetTimesJob::ExecuteResponse");
    auto& reader = GetReader();
    std::size_t count = 0;
    reader >> count;
    TRACER() << "Execute files: " << count;
    if (reader.IsBad()) {
        SetResult(EIO);
        return {};
    }
    if (IsDone()) {
        return {};
    }

    for (std::size_t i = 0; i < count; ++i) {
        std::uint64_t inode = 0;
        bool hasAtime = false;
        bool hasMtime = false;
        timespec atime {};
        timespec mtime {};
        reader >> inode;
        reader >> hasAtime;
        reader >> atime;
        reader >> hasMtime;
        reader >> mtime;
        if (reader.IsBad()) {
            SetResult(EIO);
            break;
        }

        const std::filesystem::path path = GetLeaf(inode, fileTree).GetFullPath();
        const std::array<timespec, 2> times {
            hasAtime ? atime : timespec { .tv_sec = 0, .tv_nsec = UTIME_OMIT },
            hasMtime ? mtime : timespec { .tv_sec = 0, .tv_nsec = UTIME_OMIT },
        };
        if (utimensat(AT_FDCWD, path.c_str(), times.data(), AT_SYMLINK_NOFOLLOW) != 0) {
            LOGGER() << "[ResponseSetTimesJob] " << "utimensat failed: " << path << " error: " << errno;
        }
        fileTree.GetServerFiles().GetOwnChanges().Add(path);
    }

    return {};
}

} // namespace FastTransport::TaskQueue
