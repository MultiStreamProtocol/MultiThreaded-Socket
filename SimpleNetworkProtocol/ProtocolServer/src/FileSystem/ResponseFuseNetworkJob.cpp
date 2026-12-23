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
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"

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
    FileTree& tree = *parent.GetTree();
    // The client keeps what it is told about the name, missing or not.
    tree.WatchDirectory(parent);

    const std::filesystem::path path = parent.GetFullPath() / name;
    struct stat stbuf {};
    if (stat(path.c_str(), &stbuf) != 0) {
        const int error = errno;
        if (error == ENOENT) {
            parent.RemoveChild(name);
        }
        writer << error;
        return nullptr;
    }

    auto child = parent.FindChild(name);
    // Something else may have taken the name while nobody watched.
    if (child != nullptr && (replace || child->GetType() != FileTypeFromMode(stbuf.st_mode))) {
        parent.RemoveChild(name);
        child = nullptr;
    }
    const std::uintmax_t size = S_ISREG(stbuf.st_mode) ? static_cast<std::uintmax_t>(stbuf.st_size) : 0; // NOLINT(hicpp-signed-bitwise)
    Leaf& leaf = child != nullptr ? *child : parent.AddChild(std::filesystem::path(name), FileTypeFromMode(stbuf.st_mode), size);

    leaf.AddRef();
    // Read again what may have changed before the watch began.
    if (tree.WatchDirectory(leaf) && stat(path.c_str(), &stbuf) != 0) {
        writer << errno;
        tree.ReleaseReferences(leaf, 1);
        return nullptr;
    }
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

std::filesystem::path ResponseFuseNetworkJob::GetFilePath(const Leaf& leaf)
{
    if (leaf.IsDetached()) {
        const auto handle = leaf.GetOpenHandle();
        if (const auto* file = handle != nullptr ? dynamic_cast<const FileSystem::NativeFile*>(handle->file2.get()) : nullptr; file != nullptr) {
            return std::filesystem::path("/proc/self/fd") / std::to_string(file->GetHandle());
        }
    }
    return leaf.GetFullPath();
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
