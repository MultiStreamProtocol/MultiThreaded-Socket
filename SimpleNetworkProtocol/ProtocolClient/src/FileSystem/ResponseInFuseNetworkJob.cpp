#include "ResponseInFuseNetworkJob.hpp"

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileCache/ResizeLeafCacheJob.hpp"
#include "FileKind.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "PendingRequests.hpp"
#include "RemoteFileSystem.hpp"

namespace FastTransport::TaskQueue {

void ResponseInFuseNetworkJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // See FuseNetworkJob::Accept for rationale on static_cast over dynamic_cast.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<ResponseInFuseNetworkJob> fuseNetworkJob(static_cast<ResponseInFuseNetworkJob*>(job.release()));
    dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleResponseInFuseNetworkJob(std::move(fuseNetworkJob));
}

ResponseInFuseNetworkJob::Message ResponseInFuseNetworkJob::ExecuteAsBad(ITaskScheduler& scheduler, FileTree& fileTree)
{
    _reader.Refuse(sizeof(MessageType));
    return ExecuteResponse(scheduler, {}, fileTree);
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

FileSystem::WaitingRequest ResponseInFuseNetworkJob::TakeRequest(ITaskScheduler& scheduler, std::uint64_t requestId)
{
    auto request = dynamic_cast<IClientTaskScheduler&>(scheduler).GetPendingRequests().Take(requestId);
    if (request == nullptr) {
        LOGGER() << "[ResponseInFuseNetworkJob] " << "answer to an unknown request: " << requestId;
    }
    return request;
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

void ResponseInFuseNetworkJob::ReadAttributes(struct stat& attr)
{
    std::uint64_t links = 0; // nlink_t is not as wide everywhere
    _reader >> attr.st_ino;
    _reader >> attr.st_mode;
    _reader >> links;
    attr.st_nlink = static_cast<nlink_t>(links);
    _reader >> attr.st_size;
    _reader >> attr.st_uid;
    _reader >> attr.st_gid;
    _reader >> attr.st_mtim;
    _reader >> attr.st_atim;
    _reader >> attr.st_ctim;
    _reader >> attr.st_rdev;
}

bool ResponseInFuseNetworkJob::TakeLocalAnswer(ITaskScheduler& scheduler, FileTree& fileTree, std::uint64_t requestId)
{
    if (requestId != NoWaitingRequest) {
        return false;
    }
    std::uint64_t parentId = 0;
    std::string name;
    int error = 0;
    _reader >> parentId;
    _reader >> name;
    _reader >> error;
    if (_change.Empty()) {
        LOGGER() << "[ResponseInFuseNetworkJob] " << "answer to an unknown change: " << name;
        return true;
    }
    LocalChanges::End(fileTree, _change);
    Leaf& leaf = *_change.leaf;
    if (error != 0) {
        // Removed again before the server was started anew.
        if (!leaf.IsDetached()) {
            LocalChanges::Refuse(fileTree, _change, error);
        }
        return true;
    }
    struct stat attr {};
    ReadAttributes(attr);
    const bool existed = attr.st_ino != leaf.GetServerInode();
    if (existed && _change.kind == LocalChange::Kind::Link) {
        // Someone else replaced the file: the name is not this one's.
        fileTree.QueueServerForget(attr.st_ino, 1);
        LocalChanges::Refuse(fileTree, _change, ESTALE);
        return true;
    }
    if (existed) {
        fileTree.GetClientSession().ReplaceServerInode(leaf, attr.st_ino);
        // It is a file someone else made.
        leaf.Client().SetNoXattrs(false);
    }
    if (!leaf.Client().HasWritesInFlight()) {
        leaf.Client().SetServerMtime(attr.st_mtim);
    }
    if (!leaf.Client().ChangedSince(_change.changes)) {
        attr.st_ino = GetINode(leaf);
        leaf.Client().UpdateAttributes(attr);
    }
    if (S_ISREG(attr.st_mode) && std::cmp_not_equal(attr.st_size, 0) && existed) { // NOLINT(bugprone-signed-bitwise)
        // Someone else was faster: their data stays where the client wrote none.
        LOGGER() << "[ResponseInFuseNetworkJob] " << "conflict: created by the client and by someone else: " << name;
        leaf.Client().NoteForeignChange();
        leaf.Client().InvalidateAttributes();
        const auto size = leaf.Client().GetLocalSize().value_or(static_cast<std::uintmax_t>(attr.st_size));
        UpdateData(scheduler, leaf, GetINode(leaf), size, DataChange::Foreign, nullptr, [](fuse_req_t) { return 0; });
    }
    return true;
}

int ResponseInFuseNetworkJob::ReadEntry(FileTree& fileTree, const FileSystem::ClientSession::SentRequest& sent, fuse_entry_param& entry)
{
    auto& reader = GetReader();
    fuse_ino_t parentId = 0;
    std::string name;
    int error = 0;
    reader >> parentId;
    reader >> name;
    reader >> error;
    if (error != 0) {
        _missingIn = parentId;
        _missingName = std::move(name);
        return error;
    }

    entry = {};
    ReadAttributes(entry.attr);

    entry.attr_timeout = fileTree.GetKernelTimeout();
    entry.entry_timeout = fileTree.GetKernelTimeout();

    const std::filesystem::file_type type = ToFileType(ToFileKind(entry.attr.st_mode));
    const uintmax_t size = entry.attr.st_size;

    const auto parentLeaf = parentId == FUSE_ROOT_ID
        ? fileTree.GetRoot().shared_from_this()
        : fileTree.FindLeafByServerInode(parentId);
    if (parentLeaf == nullptr) {
        return ENOENT;
    }

    Leaf& newLeaf = parentLeaf->AddOrReplaceChild(std::filesystem::path(name), type, size, entry.attr.st_ino);
    if (newLeaf.Client().ChangedSince(sent.changes)) {
        // The attributes may predate the change: nobody keeps them.
        newLeaf.Client().ShowOwnChanges(entry.attr);
        newLeaf.Client().NoteLastAttributes(entry.attr);
        entry.attr_timeout = 0.0;
    } else {
        _entryChange = CheckData(newLeaf, entry.attr);
        newLeaf.Client().UpdateAttributes(entry.attr);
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

void ResponseInFuseNetworkJob::NoteMissing(FileTree& fileTree)
{
    const auto parent = _missingIn == FastTransport::FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(_missingIn);
    if (parent != nullptr && !fileTree.GetClientSession().IsNameChanging(*parent, _missingName)) {
        parent->RemoveChild(_missingName);
        parent->Directory().NoteMissing(_missingName);
    }
}

ResponseInFuseNetworkJob::DataChange ResponseInFuseNetworkJob::CheckData(Leaf& leaf, const struct stat& attr)
{
    // A write on its way brings the size and the mtime itself.
    if (!S_ISREG(attr.st_mode) || leaf.Client().HasWritesInFlight()) { // NOLINT(bugprone-signed-bitwise)
        return DataChange::None;
    }
    if (leaf.Client().NoteServerMtime(attr.st_mtim)) {
        leaf.Client().NoteForeignChange();
        return DataChange::Foreign;
    }
    return leaf.Client().GetSize() != static_cast<std::uintmax_t>(attr.st_size) ? DataChange::Resized : DataChange::None;
}

void ResponseInFuseNetworkJob::TakeListed(ITaskScheduler& scheduler, Leaf& leaf, fuse_ino_t inode, const struct stat& attr, bool noXattrs, const std::string& linkTarget, const FileSystem::ClientSession::SentRequest& sent)
{
    // Every read the kernel sends after the reply to a listing runs after the
    // update, on the same shard; the attributes the client keeps are as old as the data.
    if (leaf.Client().ChangedSince(sent.changes)) {
        return;
    }
    const DataChange change = CheckData(leaf, attr);
    if (change != DataChange::None) {
        leaf.Client().InvalidateAttributes();
    }
    // The server watches the listed directory, so it tells of changes of the files in it, but
    // not of what happens in the directories.
    if (leaf.GetType() != std::filesystem::file_type::directory) {
        struct stat known = attr;
        leaf.Client().UpdateAttributes(known);
    } else {
        leaf.Client().NoteListedAttributes(attr);
    }
    if (!linkTarget.empty()) {
        leaf.Client().SetLinkTarget(linkTarget);
    }
    leaf.Client().SetNoXattrs(noXattrs);
    if (change != DataChange::None) {
        UpdateData(scheduler, leaf, inode, static_cast<std::uintmax_t>(attr.st_size), change, nullptr, [](fuse_req_t) { return 0; });
    }
}

void ResponseInFuseNetworkJob::ReadStatus(Status& status)
{
    int error = 0; // none
    _reader >> error;
    ReadAttributes(status.attr);
    _reader >> status.noXattrs;
    _reader >> status.linkTarget;
}

bool ResponseInFuseNetworkJob::IsStatusCurrent(FileTree& fileTree, const Leaf& leaf, const Status& status)
{
    const auto& client = leaf.Client();
    if (leaf.IsDetached() || leaf.GetType() != ToFileType(ToFileKind(status.attr.st_mode)) || client.HasWritesInFlight()
        || !fileTree.GetClientSession().GetRequestOrder().IsDone(client.GetLastRequest())) {
        return false;
    }
    // Writes run on other threads of the server: the answer to a later one may come first.
    const auto& known = client.GetServerMtime();
    return !known || std::pair(known->tv_sec, known->tv_nsec) <= std::pair(status.attr.st_mtim.tv_sec, status.attr.st_mtim.tv_nsec);
}

void ResponseInFuseNetworkJob::KeepStatus(Leaf& leaf, const Status& status)
{
    struct stat attr = status.attr;
    leaf.Client().UpdateAttributes(attr);
    leaf.Client().SetNoXattrs(status.noXattrs);
    if (!status.linkTarget.empty()) {
        leaf.Client().SetLinkTarget(status.linkTarget);
    }
}

void ResponseInFuseNetworkJob::UpdateData(ITaskScheduler& scheduler, Leaf& leaf, fuse_ino_t inode, std::uintmax_t size, DataChange change, FileSystem::WaitingRequest request, std::move_only_function<int(fuse_req_t)> reply)
{
    leaf.Client().NoteSize(size);
    if (change == DataChange::Foreign) {
        TRACE_LOGGER() << "[ResponseInFuseNetworkJob] " << "changed by someone else, cache dropped: " << leaf.GetName() << " inode: " << inode;
        scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), inode, size,
            ResizeLeafCacheJob::ForeignChange { .notifier = RemoteFileSystem::notifier.load() }, std::move(request), std::move(reply)));
    } else {
        scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), inode, size, ResizeLeafCacheJob::Written {}, std::move(request), std::move(reply)));
    }
}

void ResponseInFuseNetworkJob::ReplyEntry(ITaskScheduler& scheduler, FileSystem::WaitingRequest request, const fuse_entry_param& entry, std::move_only_function<int(fuse_req_t)> reply)
{
    if (auto* leaf = ToClientLeaf(entry.ino); leaf != nullptr && _entryChange != DataChange::None) {
        UpdateData(scheduler, *leaf, entry.ino, static_cast<std::uintmax_t>(entry.attr.st_size), _entryChange, std::move(request), std::move(reply));
        return;
    }
    FUSE_ASSERT_REPLY(reply(FUSE_UNTRACK(request)));
}

} // namespace FastTransport::TaskQueue
