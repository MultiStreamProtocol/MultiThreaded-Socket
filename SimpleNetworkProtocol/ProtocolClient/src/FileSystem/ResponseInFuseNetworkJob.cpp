#include "ResponseInFuseNetworkJob.hpp"

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileCache/ResizeLeafCacheJob.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "RemoteFileSystem.hpp"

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

int ResponseInFuseNetworkJob::ReadEntry(FileTree& fileTree, fuse_req_t request, fuse_entry_param& entry)
{
    const auto sent = fileTree.TakeSentRequest(request);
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

    entry.attr_timeout = fileTree.GetKernelTimeout();
    entry.entry_timeout = fileTree.GetKernelTimeout();

    const std::filesystem::file_type type = S_ISDIR(entry.attr.st_mode) ? std::filesystem::file_type::directory : std::filesystem::file_type::regular; // NOLINT(hicpp-signed-bitwise)
    const uintmax_t size = entry.attr.st_size;

    const auto parentLeaf = parentId == FUSE_ROOT_ID
        ? fileTree.GetRoot().shared_from_this()
        : fileTree.FindLeafByServerInode(parentId);
    if (parentLeaf == nullptr) {
        return ENOENT;
    }

    Leaf& newLeaf = parentLeaf->AddOrReplaceChild(std::filesystem::path(name), type, size, entry.attr.st_ino);
    if (newLeaf.ChangedSince(sent.changes)) {
        // The attributes may predate the change: nobody keeps them.
        newLeaf.ShowPendingTimes(entry.attr);
        entry.attr_timeout = 0.0;
    } else {
        _entryChange = CheckData(newLeaf, entry.attr);
        newLeaf.UpdateAttributes(entry.attr);
    }
    entry.ino = GetINode(newLeaf);
    entry.attr.st_ino = entry.ino;

    // The kernel receives this inode via the reply and will hold a reference
    // until it sends forget. Track that locally so the Leaf survives a later
    // RemoveChild (e.g. via NotifyInvalEntry or unlink) that drops the
    // parent's shared_ptr while the kernel still references the inode.
    newLeaf.AddServerLookup();
    return 0;
}

ResponseInFuseNetworkJob::DataChange ResponseInFuseNetworkJob::CheckData(Leaf& leaf, const struct stat& attr)
{
    // A write on its way brings the size and the mtime itself.
    if (!S_ISREG(attr.st_mode) || leaf.HasWritesInFlight()) { // NOLINT(hicpp-signed-bitwise)
        return DataChange::None;
    }
    if (leaf.NoteServerMtime(attr.st_mtim)) {
        return DataChange::Foreign;
    }
    return leaf.GetSize() != static_cast<std::uintmax_t>(attr.st_size) ? DataChange::Resized : DataChange::None;
}

void ResponseInFuseNetworkJob::UpdateData(ITaskScheduler& scheduler, Leaf& leaf, fuse_ino_t inode, std::uintmax_t size, DataChange change, fuse_req_t request, std::function<int(fuse_req_t)> reply)
{
    if (change == DataChange::Foreign) {
        TRACE_LOGGER() << "[ResponseInFuseNetworkJob] " << "changed by someone else, cache dropped: " << leaf.GetName() << " inode: " << inode;
        scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), inode, size,
            ResizeLeafCacheJob::ForeignChange { .notifier = RemoteFileSystem::notifier.load() }, request, std::move(reply)));
    } else {
        scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), inode, size, ResizeLeafCacheJob::Written {}, request, std::move(reply)));
    }
}

void ResponseInFuseNetworkJob::ReplyEntry(ITaskScheduler& scheduler, fuse_req_t request, const fuse_entry_param& entry, std::function<int(fuse_req_t)> reply)
{
    if (auto* leaf = ToClientLeaf(entry.ino); leaf != nullptr && _entryChange != DataChange::None) {
        UpdateData(scheduler, *leaf, entry.ino, static_cast<std::uintmax_t>(entry.attr.st_size), _entryChange, request, std::move(reply));
        return;
    }
    FUSE_ASSERT_REPLY(reply(FUSE_UNTRACK(request)));
}

} // namespace FastTransport::TaskQueue
