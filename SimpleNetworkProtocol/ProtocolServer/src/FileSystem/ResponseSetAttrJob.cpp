#include "ResponseSetAttrJob.hpp"
#include <Tracy.hpp>

#include <array>
#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <stop_token>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "SetAttrFlags.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseSetAttrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    struct Attributes {
        int toSet;
        mode_t mode;
        uid_t uid;
        gid_t gid;
        off_t size;
        timespec atime;
        timespec mtime;
    } __attribute__((aligned(64)));

    timespec TimeToSet(int toSet, int setFlag, int nowFlag, const timespec& time)
    {
        if ((toSet & nowFlag) != 0) { // NOLINT(bugprone-signed-bitwise)
            return { .tv_sec = 0, .tv_nsec = UTIME_NOW };
        }
        if ((toSet & setFlag) != 0) { // NOLINT(bugprone-signed-bitwise)
            return time;
        }
        return { .tv_sec = 0, .tv_nsec = UTIME_OMIT };
    }

    // Applies the attributes in `toSet`. followsLinks: see FollowsLinks. Returns 0 or the errno of the first
    // change that failed.
    int ApplyAttributes(const std::filesystem::path& path, bool followsLinks, const Attributes& attr)
    {
        const int toSet = attr.toSet;
        // chown first: it may clear the set-user-ID bits that chmod sets.
        if ((toSet & (SetAttr::Uid | SetAttr::Gid)) != 0) { // NOLINT(bugprone-signed-bitwise)
            const uid_t uid = (toSet & SetAttr::Uid) != 0 ? attr.uid : static_cast<uid_t>(-1); // NOLINT(bugprone-signed-bitwise)
            const gid_t gid = (toSet & SetAttr::Gid) != 0 ? attr.gid : static_cast<gid_t>(-1); // NOLINT(bugprone-signed-bitwise)
            if ((followsLinks ? chown(path.c_str(), uid, gid) : lchown(path.c_str(), uid, gid)) != 0) {
                return errno;
            }
        }
        if ((toSet & SetAttr::Mode) != 0 && chmod(path.c_str(), attr.mode) != 0) { // NOLINT(bugprone-signed-bitwise)
            return errno;
        }
        if ((toSet & SetAttr::Size) != 0 && truncate(path.c_str(), attr.size) != 0) { // NOLINT(bugprone-signed-bitwise)
            return errno;
        }
        if ((toSet & (SetAttr::Atime | SetAttr::Mtime | SetAttr::AtimeNow | SetAttr::MtimeNow)) != 0) { // NOLINT(bugprone-signed-bitwise)
            const std::array<timespec, 2> times {
                TimeToSet(toSet, SetAttr::Atime, SetAttr::AtimeNow, attr.atime),
                TimeToSet(toSet, SetAttr::Mtime, SetAttr::MtimeNow, attr.mtime),
            };
            if (utimensat(AT_FDCWD, path.c_str(), times.data(), followsLinks ? 0 : AT_SYMLINK_NOFOLLOW) != 0) {
                return errno;
            }
        }
        return 0;
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseSetAttrJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseSetAttrJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t clientInode = 0;
    std::uint64_t inode = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    Attributes attr {};
    reader >> requestId;
    reader >> clientInode;
    reader >> inode;
    reader >> remoteFile;
    reader >> attr.toSet;
    reader >> attr.mode;
    reader >> attr.uid;
    reader >> attr.gid;
    reader >> attr.size;
    reader >> attr.atime;
    reader >> attr.mtime;

    TRACER() << "Execute"
             << " request: " << requestId
             << " toSet: " << attr.toSet;

    // Same message as a getattr: the client handles both the same way.
    writer << MessageType::ResponseGetAttr;
    writer << requestId;
    if (reader.IsBad()) {
        writer << SetResult(EIO);
        return {};
    }

    const Leaf& leaf = GetLeaf(inode, fileTree);
    // Before the attributes are read: the client keeps them.
    fileTree.GetServerFiles().WatchDirectory(leaf);
    const std::filesystem::path path = GetFilePath(leaf);

    int error = IsDone() ? GetDoneResult() : SetResult(ApplyAttributes(path, FollowsLinks(leaf), attr));
    if (!leaf.IsDetached() && !IsDone()) {
        fileTree.GetServerFiles().GetOwnChanges().Add(path);
    }
    struct stat stbuf {};
    if (error == 0 && Stat(leaf, stbuf) != 0) {
        error = errno;
    }
    writer << error;
    if (error == 0) {
        writer << clientInode;
        writer << stbuf.st_mode;
        writer << static_cast<std::uint64_t>(stbuf.st_nlink); // as WriteAttributes
        writer << stbuf.st_size;
        writer << stbuf.st_uid;
        writer << stbuf.st_gid;
        writer << stbuf.st_mtim;
        writer << stbuf.st_atim;
        writer << stbuf.st_ctim;
        writer << stbuf.st_rdev;
    }

    return {};
}

} // namespace FastTransport::TaskQueue
