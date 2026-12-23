#include "ResponseFuseNetworkJob.hpp"

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

#include "IServerTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Job.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseFuseNetworkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    std::filesystem::file_type FileTypeFromMode(mode_t mode)
    {
        switch (mode & S_IFMT) { // NOLINT(hicpp-signed-bitwise)
        case S_IFDIR:
            return std::filesystem::file_type::directory;
        case S_IFREG:
            return std::filesystem::file_type::regular;
        case S_IFLNK:
            return std::filesystem::file_type::symlink;
        case S_IFIFO:
            return std::filesystem::file_type::fifo;
        case S_IFSOCK:
            return std::filesystem::file_type::socket;
        case S_IFCHR:
            return std::filesystem::file_type::character;
        case S_IFBLK:
            return std::filesystem::file_type::block;
        default:
            return std::filesystem::file_type::unknown;
        }
    }
} // namespace

void ResponseFuseNetworkJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // See FuseNetworkJob::Accept for rationale on static_cast over dynamic_cast.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<ResponseFuseNetworkJob> fuseNetworkJob(static_cast<ResponseFuseNetworkJob*>(job.release()));
    dynamic_cast<IServerTaskScheduler&>(scheduler).ScheduleResponseFuseNetworkJob(std::move(fuseNetworkJob));
}

void ResponseFuseNetworkJob::InitReader(Reader&& reader)
{
    _reader = std::move(reader);
}

ResponseFuseNetworkJob::Reader& ResponseFuseNetworkJob::GetReader()
{
    return _reader;
}

ResponseFuseNetworkJob::Message ResponseFuseNetworkJob::GetFreeReadPackets()
{
    return _reader.GetPackets();
}

ResponseFuseNetworkJob::Leaf& ResponseFuseNetworkJob::GetLeaf(std::uint64_t inode, FileTree& fileTree)
{
    return inode == FastTransport::FileSystem::RootInode ? fileTree.GetRoot() : *(reinterpret_cast<Leaf*>(inode)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}

std::uint64_t ResponseFuseNetworkJob::GetINode(const Leaf& leaf)
{
    return reinterpret_cast<std::uint64_t>(&leaf); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

ResponseFuseNetworkJob::Leaf* ResponseFuseNetworkJob::WriteEntry(Writer& writer, Leaf& parent, const std::string& name, bool replace)
{
    const std::filesystem::path path = parent.GetFullPath() / name;
    struct stat stbuf {};
    if (stat(path.c_str(), &stbuf) != 0) {
        writer << errno;
        return nullptr;
    }

    auto child = parent.FindChild(name);
    if (child != nullptr && replace) {
        parent.RemoveChild(name);
        child = nullptr;
    }
    const std::uintmax_t size = S_ISREG(stbuf.st_mode) ? static_cast<std::uintmax_t>(stbuf.st_size) : 0; // NOLINT(hicpp-signed-bitwise)
    Leaf& leaf = child != nullptr ? *child : parent.AddChild(std::filesystem::path(name), FileTypeFromMode(stbuf.st_mode), size);

    leaf.AddRef();
    writer << 0; // No error
    writer << GetINode(leaf);
    writer << stbuf.st_mode;
    writer << stbuf.st_nlink;
    // The size on disk: the Leaf keeps the size it was created with.
    writer << size;
    writer << stbuf.st_uid;
    writer << stbuf.st_gid;
    writer << stbuf.st_mtim;
    writer << stbuf.st_atim;
    writer << stbuf.st_ctim;
    return &leaf;
}

void ResponseFuseNetworkJob::SetCreatorAttributes(const std::filesystem::path& path, mode_t mode, uid_t uid, gid_t gid)
{
    constexpr mode_t PermissionBits = 07777;
    if (chmod(path.c_str(), mode & PermissionBits) != 0) {
        LOGGER() << "[ResponseFuseNetworkJob] " << "chmod " << path << " failed, errno: " << errno;
    }
    if (geteuid() == 0 && lchown(path.c_str(), uid, gid) != 0) {
        LOGGER() << "[ResponseFuseNetworkJob] " << "lchown " << path << " failed, errno: " << errno;
    }
}

} // namespace FastTransport::TaskQueue
