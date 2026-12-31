#include "ResponseFuseNetworkJob.hpp"
#include "RequestProgress.hpp"

#include <array>
#include <cerrno>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <system_error>
#include <unistd.h>

#include "IServerTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Job.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"
#include "ServerXattr.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseFuseNetworkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

std::filesystem::file_type ResponseFuseNetworkJob::FileTypeFromMode(mode_t mode)
{
    switch (mode & S_IFMT) { // NOLINT(bugprone-signed-bitwise)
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

void ResponseFuseNetworkJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // See FuseNetworkJob::Accept for rationale on static_cast over dynamic_cast.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<ResponseFuseNetworkJob> fuseNetworkJob(static_cast<ResponseFuseNetworkJob*>(job.release()));
    dynamic_cast<IServerTaskScheduler&>(scheduler).ScheduleResponseFuseNetworkJob(std::move(fuseNetworkJob));
}

void ResponseFuseNetworkJob::Refuse() noexcept
{
    _reader.Refuse(sizeof(MessageType));
    _result = EIO;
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

int ResponseFuseNetworkJob::GetDoneResult() const noexcept
{
    return _progress != nullptr ? _progress->GetError(_reader.GetId()) : 0;
}

ResponseFuseNetworkJob::Leaf& ResponseFuseNetworkJob::GetLeaf(std::uint64_t inode, FileTree& fileTree)
{
    if (inode == FastTransport::FileSystem::RootInode) {
        return fileTree.GetRoot();
    }
    // The tree holds it, or the client's references do.
    if (const auto leaf = fileTree.GetServerFiles().FindIssuedLeaf(inode); leaf != nullptr) {
        return *leaf;
    }
    // Not told to a client yet.
    const auto leaf = fileTree.FindLeafByServerInode(inode);
    return leaf != nullptr ? *leaf : fileTree.GetServerFiles().GetStaleLeaf();
}

std::uint64_t ResponseFuseNetworkJob::GetINode(Leaf& leaf)
{
    return leaf.GetTree()->GetServerFiles().IssueServerInode(leaf);
}

ResponseFuseNetworkJob::Leaf* ResponseFuseNetworkJob::WriteEntry(Writer& writer, Leaf& parent, const std::string& name, bool replace, std::uint64_t newInode)
{
    FileTree& tree = *parent.GetTree();
    // The client keeps what it is told about the name, missing or not.
    tree.GetServerFiles().WatchDirectory(parent);

    const std::filesystem::path path = parent.GetFullPath() / name;
    struct stat stbuf {};
    if (lstat(path.c_str(), &stbuf) != 0) {
        const int error = errno;
        if (error == ENOENT) {
            parent.RemoveChild(name);
        }
        writer << error;
        return nullptr;
    }

    Leaf& leaf = tree.GetServerFiles().BindEntry(parent, name, stbuf, FileTypeFromMode(stbuf.st_mode), replace);

    leaf.AddRef();
    // Read again what may have changed before the watch began.
    if (tree.GetServerFiles().WatchDirectory(leaf) && lstat(path.c_str(), &stbuf) != 0) {
        writer << errno;
        tree.GetServerFiles().ReleaseReferences(leaf, 1);
        return nullptr;
    }
    if (newInode != 0 && !leaf.HasServerInode()) {
        tree.GetServerFiles().ReclaimServerInode(leaf, newInode);
    } else if (newInode != 0 && leaf.GetServerInode() != newInode) {
        // Someone else created it first, and the client heard of it by another ID.
        tree.GetServerFiles().AddServerInodeAlias(leaf, newInode);
    }
    WriteAttributes(writer, GetINode(leaf), stbuf);
    return &leaf;
}

void ResponseFuseNetworkJob::WriteKnownEntry(Writer& writer, Leaf& leaf)
{
    struct stat stbuf {};
    if (Stat(leaf, stbuf) != 0) {
        writer << errno;
        return;
    }
    WriteAttributes(writer, leaf.GetServerInode(), stbuf);
}

void ResponseFuseNetworkJob::WriteAttributes(Writer& writer, std::uint64_t inode, const struct stat& stbuf)
{
    writer << 0; // No error
    writer << inode;
    writer << stbuf.st_mode;
    // Of a fixed width: nlink_t has 8 bytes on x86-64 and 4 on arm64.
    writer << static_cast<std::uint64_t>(stbuf.st_nlink);
    // The size on disk: the Leaf keeps the size it was created with.
    writer << (S_ISREG(stbuf.st_mode) || S_ISLNK(stbuf.st_mode) ? static_cast<std::uintmax_t>(stbuf.st_size) : 0); // NOLINT(bugprone-signed-bitwise)
    writer << stbuf.st_uid;
    writer << stbuf.st_gid;
    writer << stbuf.st_mtim;
    writer << stbuf.st_atim;
    writer << stbuf.st_ctim;
    writer << stbuf.st_rdev;
}

void ResponseFuseNetworkJob::WriteStatus(Writer& writer, std::uint64_t inode, const struct stat& status, const std::filesystem::path& path)
{
    std::string linkTarget;
    if (S_ISLNK(status.st_mode)) { // NOLINT(bugprone-signed-bitwise)
        std::error_code ignored;
        linkTarget = std::filesystem::read_symlink(path, ignored).native();
    }
    WriteAttributes(writer, inode, status);
    writer << HasNoXattrs(path);
    writer << linkTarget;
}

std::filesystem::path ResponseFuseNetworkJob::GetFilePath(const Leaf& leaf)
{
    if (leaf.IsDetached()) {
        const auto handle = leaf.Server().GetOpenHandle();
        if (const auto* file = handle != nullptr ? dynamic_cast<const FileSystem::NativeFile*>(handle->file2.get()) : nullptr; file != nullptr) {
            return std::filesystem::path("/proc/self/fd") / std::to_string(file->GetHandle());
        }
    }
    return leaf.GetFullPath();
}

bool ResponseFuseNetworkJob::FollowsLinks(const Leaf& leaf)
{
    return leaf.IsDetached() || leaf.GetParent() == nullptr;
}

int ResponseFuseNetworkJob::Stat(const Leaf& leaf, struct stat& stbuf)
{
    const auto path = GetFilePath(leaf);
    return FollowsLinks(leaf) ? stat(path.c_str(), &stbuf) : lstat(path.c_str(), &stbuf);
}

void ResponseFuseNetworkJob::SetCreatorAttributes(const std::filesystem::path& path, mode_t mode, uid_t uid, gid_t gid, const timespec& mtime)
{
    constexpr mode_t PermissionBits = 07777;
    // A symbolic link has no mode of its own: chmod would change its target.
    if (!S_ISLNK(mode) && chmod(path.c_str(), mode & PermissionBits) != 0) { // NOLINT(bugprone-signed-bitwise)
        LOGGER() << "[ResponseFuseNetworkJob] " << "chmod " << path << " failed, errno: " << errno;
    }
    if (geteuid() == 0 && lchown(path.c_str(), uid, gid) != 0) {
        LOGGER() << "[ResponseFuseNetworkJob] " << "lchown " << path << " failed, errno: " << errno;
    }
    const std::array<timespec, 2> times { timespec { .tv_sec = 0, .tv_nsec = UTIME_OMIT }, mtime };
    if (mtime.tv_sec != 0 && utimensat(AT_FDCWD, path.c_str(), times.data(), AT_SYMLINK_NOFOLLOW) != 0) {
        LOGGER() << "[ResponseFuseNetworkJob] " << "utimensat " << path << " failed, errno: " << errno;
    }
}

} // namespace FastTransport::TaskQueue
