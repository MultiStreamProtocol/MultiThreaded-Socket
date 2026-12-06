#include "ResponseInFuseNetworkJob.hpp"

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <string>
#include <sys/stat.h>

#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Job.hpp"
#include "Leaf.hpp"

namespace FastTransport::TaskQueue {

void ResponseInFuseNetworkJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // See FuseNetworkJob::Accept for rationale on static_cast over dynamic_cast.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<ResponseInFuseNetworkJob> fuseNetworkJob(static_cast<ResponseInFuseNetworkJob*>(job.release()));
    dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleResponseInFuseNetworkJob(std::move(fuseNetworkJob));
}

void ResponseInFuseNetworkJob::InitReader(Reader&& reader)
{
    _reader = std::move(reader);
}

ResponseInFuseNetworkJob::Reader& ResponseInFuseNetworkJob::GetReader()
{
    return _reader;
}

ResponseInFuseNetworkJob::Message ResponseInFuseNetworkJob::GetFreeReadPackets()
{
    return _reader.GetPackets();
}

ResponseInFuseNetworkJob::Leaf& ResponseInFuseNetworkJob::GetLeaf(std::uint64_t inode, FileTree& fileTree)
{
    return inode == FastTransport::FileSystem::RootInode ? fileTree.GetRoot() : *(reinterpret_cast<Leaf*>(inode)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}

ResponseInFuseNetworkJob::FileHandle& ResponseInFuseNetworkJob::GetFileHandle(fuse_file_info* fileInfo)
{
    return *(reinterpret_cast<FileHandle*>(fileInfo->fh)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}

std::uint64_t ResponseInFuseNetworkJob::GetINode(const Leaf& leaf)
{
    // The kernel knows the root as FUSE_ROOT_ID, not by its address; only the
    // root has no parent.
    if (leaf.GetParent() == nullptr) {
        return FastTransport::FileSystem::RootInode;
    }
    return reinterpret_cast<std::uint64_t>(&leaf); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

int ResponseInFuseNetworkJob::ReadEntry(FileTree& fileTree, fuse_entry_param& entry)
{
    auto& reader = GetReader();
    fuse_ino_t parentId = 0;
    std::string name;
    int error = 0;
    reader >> parentId;
    reader >> name;
    reader >> error;
    if (error != 0) {
        return error;
    }

    entry = {};
    reader >> entry.attr.st_ino;
    reader >> entry.attr.st_mode;
    reader >> entry.attr.st_nlink;
    reader >> entry.attr.st_size;
    reader >> entry.attr.st_uid;
    reader >> entry.attr.st_gid;
    reader >> entry.attr.st_mtim;
    reader >> entry.attr.st_atim;
    reader >> entry.attr.st_ctim;

    entry.attr_timeout = 1000.0;
    entry.entry_timeout = 1000.0;

    const std::filesystem::file_type type = S_ISDIR(entry.attr.st_mode) ? std::filesystem::file_type::directory : std::filesystem::file_type::regular; // NOLINT(hicpp-signed-bitwise)
    const uintmax_t size = entry.attr.st_size;

    const auto parentLeaf = parentId == FUSE_ROOT_ID
        ? fileTree.GetRoot().shared_from_this()
        : fileTree.FindLeafByServerInode(parentId);
    if (parentLeaf == nullptr) {
        return ENOENT;
    }

    const Leaf& newLeaf = parentLeaf->AddOrReplaceChild(std::filesystem::path(name), type, size, entry.attr.st_ino);
    entry.ino = GetINode(newLeaf);
    entry.attr.st_ino = entry.ino;

    // The kernel receives this inode via the reply and will hold a reference
    // until it sends forget. Track that locally so the Leaf survives a later
    // RemoveChild (e.g. via NotifyInvalEntry or unlink) that drops the
    // parent's shared_ptr while the kernel still references the inode.
    newLeaf.AddRef();
    return 0;
}

} // namespace FastTransport::TaskQueue
