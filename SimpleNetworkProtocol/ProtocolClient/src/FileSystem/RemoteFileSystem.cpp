#include "RemoteFileSystem.hpp"

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

#include "ClientSettings.hpp"
#include "CopyCachedRangeJob.hpp"
#include "FuseReadFileJob.hpp"
#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPacket.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "PayloadSize.hpp"
#include "ReadFuseBuffer.hpp"
#include "ReleaseLeafRefJob.hpp"
#include "RequestCopyRangeJob.hpp"
#include "RequestCreateJob.hpp"
#include "RequestFlushJob.hpp"
#include "RequestForgetMultiJob.hpp"
#include "RequestFsyncJob.hpp"
#include "RequestGetAttrJob.hpp"
#include "RequestGetXattrJob.hpp"
#include "RequestLinkJob.hpp"
#include "RequestLookupJob.hpp"
#include "RequestMknodJob.hpp"
#include "RequestOpenDirJob.hpp"
#include "RequestOpenJob.hpp"
#include "RequestReadDirJob.hpp"
#include "RequestReadDirPlusJob.hpp"
#include "RequestReadlinkJob.hpp"
#include "RequestReleaseDirJob.hpp"
#include "RequestReleaseJob.hpp"
#include "RequestRenameJob.hpp"
#include "RequestSetAttrJob.hpp"
#include "RequestSetXattrJob.hpp"
#include "RequestUnlinkJob.hpp"
#include "RequestWriteJob.hpp"
#include "SendPool.hpp"
#include "WaitingRequest.hpp"
#include "Xattr.hpp"

#define TRACER() TRACE_LOGGER() << "[RemoteFileSystem] " // NOLINT(cppcoreguidelines-macro-usage)

namespace {
FastTransport::FileSystem::FileHandle& GetFileHandle(const fuse_file_info* fileInfo)
{
    return *(reinterpret_cast<FastTransport::FileSystem::FileHandle*>(fileInfo->fh)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}
} // namespace

namespace FastTransport::TaskQueue {
RemoteFileSystem::RemoteFileSystem(std::string_view mountPoint)
    : RemoteFileSystem(mountPoint, {})
{
}

RemoteFileSystem::RemoteFileSystem(std::string_view mountPoint, std::string_view mountOptions)
    : FileSystem(mountPoint, mountOptions)
{
    _getattr = &RemoteFileSystem::FuseGetattr;
    _lookup = &RemoteFileSystem::FuseLookup;
    _opendir = &RemoteFileSystem::FuseOpendir;
    _open = &RemoteFileSystem::FuseOpen;
    _forget = &RemoteFileSystem::FuseForget;
    _forgetMulti = &RemoteFileSystem::FuseForgetmulti;
    _release = &RemoteFileSystem::FuseRelease;
    _releaseDir = &RemoteFileSystem::FuseReleaseDir;
    _read = &RemoteFileSystem::FuseRead;
    _readDir = &RemoteFileSystem::FuseReadDir;
    _readDirPlus = &RemoteFileSystem::FuseReadDirPlus;
    _writeBuf = &RemoteFileSystem::FuseWriteBuf;
    _copyFileRange = &RemoteFileSystem::FuseCopyFileRange;
    _setattr = &RemoteFileSystem::FuseSetattr;
    _mknod = &RemoteFileSystem::FuseMknod;
    _mkdir = &RemoteFileSystem::FuseMkdir;
    _symlink = &RemoteFileSystem::FuseSymlink;
    _readlink = &RemoteFileSystem::FuseReadlink;
    _link = &RemoteFileSystem::FuseLink;
    _unlink = &RemoteFileSystem::FuseUnlink;
    _rmdir = &RemoteFileSystem::FuseRmdir;
    _rename = &RemoteFileSystem::FuseRename;
    _create = &RemoteFileSystem::FuseCreate;
    _flush = &RemoteFileSystem::FuseFlush;
    _fsync = &RemoteFileSystem::FuseFsync;
    _fsyncDir = &RemoteFileSystem::FuseFsyncDir;
    _setxattr = &RemoteFileSystem::FuseSetxattr;
    _getxattr = &RemoteFileSystem::FuseGetxattr;
    _listxattr = &RemoteFileSystem::FuseListxattr;
    _removexattr = &RemoteFileSystem::FuseRemovexattr;
}

void RemoteFileSystem::FlushTimes()
{
    if (auto* client = dynamic_cast<FastTransport::TaskQueue::IClientTaskScheduler*>(scheduler); client != nullptr) {
        client->ScheduleFlushTimes();
    }
}

void RemoteFileSystem::FuseGetattr(fuse_req_t req, fuse_ino_t inode, fuse_file_info* fileInfo)
{
    FUSE_TRACK(req, "getattr");
    TRACER() << "[getattr]"
             << " request: " << req
             << " inode: " << inode;

    const FastTransport::FileSystem::RemoteFileId remoteFile = fileInfo != nullptr ? GetFileHandle(fileInfo).remoteFile : FastTransport::FileSystem::RemoteFileId::Invalid;
    scheduler->Schedule(std::make_unique<RequestGetAttrJob>(req, inode, remoteFile));
}

void RemoteFileSystem::FuseLookup(fuse_req_t req, fuse_ino_t parentId, const char* name)
{
    FUSE_TRACK(req, "lookup");
    TRACER() << "[lookup]"
             << " request: " << req
             << " parent: " << parentId
             << " name: " << name;

    scheduler->Schedule(std::make_unique<RequestLookupJob>(req, parentId, name));
}

void RemoteFileSystem::FuseOpendir(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "opendir");
    TRACER() << "[opendir]"
             << " request: " << request
             << " inode: " << inode
             << " fileInfo: " << fileInfo;

    scheduler->Schedule(std::make_unique<RequestOpenDirJob>(request, inode, fileInfo));
}

void RemoteFileSystem::FuseOpen(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "open");
    TRACER() << "[open]"
             << " request: " << request
             << " inode: " << inode
             << " fileInfo: " << fileInfo;

    if (auto* const kernel = kernelReadAhead.load(); kernel != nullptr && kernel->ReplyToOpen(request, inode, *fileInfo)) {
        return;
    }
    scheduler->Schedule(std::make_unique<RequestOpenJob>(request, inode, fileInfo));
}

void RemoteFileSystem::FuseForget(fuse_req_t request, fuse_ino_t inode, std::uint64_t nlookup)
{
    FUSE_TRACK(request, "forget");
    TRACER() << "[forget]"
             << " request: " << request
             << " inode: " << inode
             << " nlookup: " << nlookup;

    fuse_forget_data forget = { .ino = inode, .nlookup = nlookup };
    // Times the kernel set just before it forgot the file go first: after the
    // forget the server may free the inode they name.
    FlushTimes();
    // RequestForgetMultiJob also releases the client's references (Leaf
    // nlookup), the root's aside.
    scheduler->Schedule(std::make_unique<RequestForgetMultiJob>(request, std::span(&forget, 1)));
    if (inode == FUSE_ROOT_ID) {
        scheduler->Schedule(std::make_unique<ReleaseLeafRefJob>(inode, nlookup));
    }
}

void RemoteFileSystem::FuseForgetmulti(fuse_req_t request, size_t count, fuse_forget_data* forgets)
{
    FUSE_TRACK(request, "forgetmulti");
    TRACER() << "[forgetmulti]"
             << " request: " << request
             << " count: " << count
             << " forgets: " << forgets;

    FlushTimes();
    // RequestForgetMultiJob also releases the client's references, the root's
    // aside.
    scheduler->Schedule(std::make_unique<RequestForgetMultiJob>(request, std::span(forgets, count)));
    for (const auto& forget : std::span(forgets, count)) {
        if (forget.ino == FUSE_ROOT_ID) {
            scheduler->Schedule(std::make_unique<ReleaseLeafRefJob>(forget.ino, forget.nlookup));
        }
    }
}

void RemoteFileSystem::FuseRelease(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "release");
    TRACER() << "[release]"
             << " request: " << request
             << " inode: " << inode
             << " fileInfo: " << fileInfo;

    if (GetFileHandle(fileInfo).readsAhead) {
        kernelReadAhead.load()->ReplyToRelease(request, &GetFileHandle(fileInfo));
        return;
    }

    // The times set on the client reach the server with the next periodic
    // flush (eventual consistency), or before a forget, unlink or rename.
    scheduler->Schedule(std::make_unique<RequestReleaseJob>(request, inode, &GetFileHandle(fileInfo)));
}

void RemoteFileSystem::FuseReleaseDir(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "releasedir");
    TRACER() << "[releasedir]"
             << " request: " << request
             << " inode: " << inode
             << " fileInfo: " << fileInfo;

    scheduler->Schedule(std::make_unique<RequestReleaseDirJob>(request, inode, &GetFileHandle(fileInfo)));
}

void RemoteFileSystem::FuseRead(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "read");
    TRACER() << "[read]"
             << " request: " << request
             << " inode: " << inode
             << " size: " << size
             << " off: " << offset
             << " fileInfo: " << fileInfo;

    using Reader = FileCache::FuseReadFileJob::Reader;
    const auto& handle = GetFileHandle(fileInfo);
    auto reader = (fileInfo->flags & O_DIRECT) != 0 ? Reader::Direct : Reader::PageCache; // NOLINT(bugprone-signed-bitwise)
    if (handle.readsAhead) {
        reader = Reader::KernelReadAhead;
    }
    auto job = std::make_unique<FileCache::FuseReadFileJob>(request, inode, size, offset, handle.remoteFile);
    job->SetReader(reader);
    scheduler->Schedule(std::move(job));
}

void RemoteFileSystem::FuseReadDir(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "readdir");
    TRACER() << "[readdir]"
             << " request: " << request
             << " inode: " << inode
             << " size: " << size
             << " off: " << offset
             << " fileInfo: " << fileInfo;

    scheduler->Schedule(std::make_unique<RequestReadDirJob>(request, inode, size, offset, GetFileHandle(fileInfo).remoteFile));
}

void RemoteFileSystem::FuseReadDirPlus(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "readdirplus");
    TRACER() << "[readdir]"
             << " request: " << request
             << " inode: " << inode
             << " size: " << size
             << " off: " << offset
             << " fileInfo: " << fileInfo;

    scheduler->Schedule(std::make_unique<RequestReadDirPlusJob>(request, inode, size, offset, &GetFileHandle(fileInfo)));
}

ITaskScheduler* RemoteFileSystem::scheduler = nullptr; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<FastTransport::FileSystem::FuseNotifier*> RemoteFileSystem::notifier = nullptr; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
std::atomic<FastTransport::FileSystem::KernelReadAhead*> RemoteFileSystem::kernelReadAhead = nullptr; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

void RemoteFileSystem::FuseSetattr(fuse_req_t request, fuse_ino_t inode, struct stat* attr, int toSet, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "setattr");
    TRACER() << "[setattr]"
             << " request: " << request
             << " inode: " << inode
             << " toSet: " << toSet;

    const FastTransport::FileSystem::RemoteFileId remoteFile = fileInfo != nullptr ? GetFileHandle(fileInfo).remoteFile : FastTransport::FileSystem::RemoteFileId::Invalid;
    scheduler->Schedule(std::make_unique<RequestSetAttrJob>(request, inode, *attr, toSet, remoteFile, scheduler));
}

void RemoteFileSystem::FuseMknod(fuse_req_t request, fuse_ino_t parent, const char* name, mode_t mode, dev_t rdev)
{
    FUSE_TRACK(request, "mknod");
    TRACER() << "[mknod]"
             << " request: " << request
             << " parent: " << parent
             << " name: " << name
             << " mode: " << mode;

    const fuse_ctx* const context = fuse_req_ctx(request);
    scheduler->Schedule(std::make_unique<RequestMknodJob>(request, parent, name,
        RequestMknodJob::Params { .mode = mode, .rdev = rdev, .uid = context->uid, .gid = context->gid }, std::string()));
}

void RemoteFileSystem::FuseMkdir(fuse_req_t request, fuse_ino_t parent, const char* name, mode_t mode)
{
    FUSE_TRACK(request, "mkdir");
    TRACER() << "[mkdir]"
             << " request: " << request
             << " parent: " << parent
             << " name: " << name
             << " mode: " << mode;

    const fuse_ctx* const context = fuse_req_ctx(request);
    scheduler->Schedule(std::make_unique<RequestMknodJob>(request, parent, name,
        RequestMknodJob::Params { .mode = mode | S_IFDIR, .rdev = 0, .uid = context->uid, .gid = context->gid }, std::string())); // NOLINT(bugprone-signed-bitwise)
}

void RemoteFileSystem::FuseSymlink(fuse_req_t request, const char* target, fuse_ino_t parent, const char* name)
{
    FUSE_TRACK(request, "symlink");
    TRACER() << "[symlink]"
             << " request: " << request
             << " parent: " << parent
             << " name: " << name
             << " target: " << target;

    constexpr mode_t LinkMode = S_IFLNK | 0777; // NOLINT(bugprone-signed-bitwise)
    const fuse_ctx* const context = fuse_req_ctx(request);
    scheduler->Schedule(std::make_unique<RequestMknodJob>(request, parent, name,
        RequestMknodJob::Params { .mode = LinkMode, .rdev = 0, .uid = context->uid, .gid = context->gid }, target));
}

void RemoteFileSystem::FuseReadlink(fuse_req_t request, fuse_ino_t inode)
{
    FUSE_TRACK(request, "readlink");
    TRACER() << "[readlink]"
             << " request: " << request
             << " inode: " << inode;

    scheduler->Schedule(std::make_unique<RequestReadlinkJob>(request, inode));
}

void RemoteFileSystem::FuseLink(fuse_req_t request, fuse_ino_t inode, fuse_ino_t newParent, const char* newName)
{
    FUSE_TRACK(request, "link");
    TRACER() << "[link]"
             << " request: " << request
             << " inode: " << inode
             << " parent: " << newParent
             << " name: " << newName;

    scheduler->Schedule(std::make_unique<RequestLinkJob>(request, inode, newParent, newName));
}

void RemoteFileSystem::FuseUnlink(fuse_req_t request, fuse_ino_t parent, const char* name)
{
    FUSE_TRACK(request, "unlink");
    TRACER() << "[unlink]"
             << " request: " << request
             << " parent: " << parent
             << " name: " << name;

    // Times of a file go to it before its name does (see FlushTimesJob).
    FlushTimes();
    scheduler->Schedule(std::make_unique<RequestUnlinkJob>(request, parent, name, false));
}

void RemoteFileSystem::FuseRmdir(fuse_req_t request, fuse_ino_t parent, const char* name)
{
    FUSE_TRACK(request, "rmdir");
    TRACER() << "[rmdir]"
             << " request: " << request
             << " parent: " << parent
             << " name: " << name;

    FlushTimes();
    scheduler->Schedule(std::make_unique<RequestUnlinkJob>(request, parent, name, true));
}

void RemoteFileSystem::FuseRename(fuse_req_t request, fuse_ino_t parent, const char* name, fuse_ino_t newParent, const char* newName, unsigned int flags)
{
    FUSE_TRACK(request, "rename");
    TRACER() << "[rename]"
             << " request: " << request
             << " parent: " << parent
             << " name: " << name
             << " newParent: " << newParent
             << " newName: " << newName
             << " flags: " << flags;

    FlushTimes();
    scheduler->Schedule(std::make_unique<RequestRenameJob>(request, RequestRenameJob::Names { .parent = parent, .name = name, .newParent = newParent, .newName = newName }, flags));
}

void RemoteFileSystem::FuseCreate(fuse_req_t request, fuse_ino_t parent, const char* name, mode_t mode, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "create");
    TRACER() << "[create]"
             << " request: " << request
             << " parent: " << parent
             << " name: " << name
             << " mode: " << mode
             << " flags: " << fileInfo->flags;

    const fuse_ctx* const context = fuse_req_ctx(request);
    scheduler->Schedule(std::make_unique<RequestCreateJob>(request, parent, name, *fileInfo,
        RequestCreateJob::Params { .mode = mode, .uid = context->uid, .gid = context->gid }));
}

Protocol::IPacket::List RemoteFileSystem::TakePacketsForWrite(Protocol::SendPool& pool, fuse_req_t request, std::size_t size)
{
    Protocol::IPacket::List packets;
    while (packets.empty()) {
        // The other requests must find some: those of the writes come back only
        // after the main queue has sent them.
        const std::size_t forOtherRequests = Protocol::ScalePackets(ClientSettings::PacketsForOtherRequests, pool.GetPayloadSize());
        constexpr auto Patience = std::chrono::milliseconds(50);
        const std::size_t count = RequestWriteJob::PacketsFor(size, pool.GetPayloadSize());
        packets = pool.Take({}, count, count, forOtherRequests, Patience);
        const auto* const kernel = notifier.load();
        if (packets.empty() && (fuse_req_interrupted(request) != 0 || (kernel != nullptr && kernel->IsSessionOver()))) {
            FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EINTR));
            break;
        }
    }
    return packets;
}

void RemoteFileSystem::FuseWriteBuf(fuse_req_t request, fuse_ino_t inode, fuse_bufvec* bufv, off_t offset, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "write_buf");
    const size_t size = fuse_buf_size(bufv);
    TRACER() << "[write_buf]"
             << " request: " << request
             << " inode: " << inode
             << " size: " << size
             << " off: " << offset;

    const auto pool = dynamic_cast<IClientTaskScheduler&>(*scheduler).GetSendPool();
    auto packets = TakePacketsForWrite(*pool, request, size);
    if (packets.empty()) {
        return;
    }
    RequestWriteJob::LayOut(packets, size);
    const ssize_t count = ReadFuseBuffer(*bufv, packets, RequestWriteJob::DataOffset);
    if (count < 0) {
        pool->GiveBack(std::move(packets));
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), static_cast<int>(-count)));
        return;
    }

    scheduler->Schedule(std::make_unique<RequestWriteJob>(*scheduler, request, inode, GetFileHandle(fileInfo).remoteFile, offset,
        RequestWriteJob::Prepare(*pool, std::move(packets), static_cast<std::size_t>(count))));
}

void RemoteFileSystem::FuseFlush(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "flush");
    TRACER() << "[flush]"
             << " request: " << request
             << " inode: " << inode;

    scheduler->Schedule(std::make_unique<RequestFlushJob>(request, inode, &GetFileHandle(fileInfo)));
}

void RemoteFileSystem::FuseFsync(fuse_req_t request, fuse_ino_t inode, int dataOnly, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "fsync");
    TRACER() << "[fsync]"
             << " request: " << request
             << " inode: " << inode
             << " dataOnly: " << dataOnly;

    ScheduleFsync(request, inode, dataOnly != 0, fileInfo);
}

void RemoteFileSystem::FuseFsyncDir(fuse_req_t request, fuse_ino_t inode, int dataOnly, fuse_file_info* fileInfo)
{
    FUSE_TRACK(request, "fsyncdir");
    TRACER() << "[fsyncdir]"
             << " request: " << request
             << " inode: " << inode;

    ScheduleFsync(request, inode, dataOnly != 0, fileInfo);
}

void RemoteFileSystem::FuseSetxattr(fuse_req_t request, fuse_ino_t inode, const char* name, const char* value, size_t size, int flags)
{
    FUSE_TRACK(request, "setxattr");
    TRACER() << "[setxattr]"
             << " request: " << request
             << " inode: " << inode
             << " name: " << name
             << " size: " << size;

    if (!IsServedXattr(name)) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EOPNOTSUPP));
        return;
    }
    scheduler->Schedule(std::make_unique<RequestSetXattrJob>(request, inode, name, std::string(value, size), flags));
}

void RemoteFileSystem::FuseGetxattr(fuse_req_t request, fuse_ino_t inode, const char* name, size_t size)
{
    FUSE_TRACK(request, "getxattr");
    TRACER() << "[getxattr]"
             << " request: " << request
             << " inode: " << inode
             << " name: " << name
             << " size: " << size;

    // The kernel asks for security.capability before each write: that must not
    // wait for the main queue, let alone the server.
    if (!IsServedXattr(name)) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EOPNOTSUPP));
        return;
    }
    FastTransport::FileSystem::WaitingRequest waiting(request);
    if (!RequestGetXattrJob::ReplyIfNone(waiting, inode, name, size)) {
        scheduler->Schedule(std::make_unique<RequestGetXattrJob>(std::move(waiting), inode, name, size, false));
    }
}

void RemoteFileSystem::FuseListxattr(fuse_req_t request, fuse_ino_t inode, size_t size)
{
    FUSE_TRACK(request, "listxattr");
    TRACER() << "[listxattr]"
             << " request: " << request
             << " inode: " << inode
             << " size: " << size;

    const bool isRoot = fuse_req_ctx(request)->uid == 0;
    FastTransport::FileSystem::WaitingRequest waiting(request);
    if (RequestGetXattrJob::ReplyIfNone(waiting, inode, std::string(), size)) {
        return;
    }
    scheduler->Schedule(std::make_unique<RequestGetXattrJob>(std::move(waiting), inode, std::string(), size, isRoot));
}

void RemoteFileSystem::FuseRemovexattr(fuse_req_t request, fuse_ino_t inode, const char* name)
{
    FUSE_TRACK(request, "removexattr");
    TRACER() << "[removexattr]"
             << " request: " << request
             << " inode: " << inode
             << " name: " << name;

    if (!IsServedXattr(name)) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EOPNOTSUPP));
        return;
    }
    scheduler->Schedule(std::make_unique<RequestSetXattrJob>(request, inode, name, std::nullopt, 0));
}

void RemoteFileSystem::ScheduleFsync(fuse_req_t request, fuse_ino_t inode, bool dataOnly, fuse_file_info* fileInfo)
{
    // Here, not in the job: the main queue may be blocked when the server is gone,
    // and the fsync must fail then too.
    auto& pending = dynamic_cast<IClientTaskScheduler&>(*scheduler).GetPendingSyncs();
    const auto syncId = pending.Add(request);
    scheduler->Schedule(std::make_unique<RequestFsyncJob>(pending, syncId, inode, &GetFileHandle(fileInfo), dataOnly));
}

void RemoteFileSystem::FuseCopyFileRange(fuse_req_t request, fuse_ino_t inodeIn, off_t offsetIn, fuse_file_info* fileInfoIn,
    fuse_ino_t inodeOut, off_t offsetOut, fuse_file_info* fileInfoOut, size_t length, int flags)
{
    FUSE_TRACK(request, "copy_file_range");
    TRACER() << "[copy_file_range]"
             << " request: " << request
             << " inodeIn: " << inodeIn
             << " offsetIn: " << offsetIn
             << " inodeOut: " << inodeOut
             << " offsetOut: " << offsetOut
             << " length: " << length;

    if (flags != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EINVAL));
        return;
    }
    const RequestCopyRangeJob::Place from { .inode = inodeIn, .file = GetFileHandle(fileInfoIn).remoteFile, .offset = offsetIn };
    const RequestCopyRangeJob::Place destination { .inode = inodeOut, .file = GetFileHandle(fileInfoOut).remoteFile, .offset = offsetOut };
    if (length == 0 || length > CopyCachedRangeJob::MaxLength) {
        scheduler->Schedule(std::make_unique<RequestCopyRangeJob>(request, from, destination, length));
        return;
    }
    // Here, not in a job: no queue may wait for packets.
    auto pool = dynamic_cast<IClientTaskScheduler&>(*scheduler).GetSendPool();
    auto packets = TakePacketsForWrite(*pool, request, length);
    if (!packets.empty()) {
        scheduler->Schedule(std::make_unique<CopyCachedRangeJob>(std::make_unique<RangeCopy>(request, from, destination, length, std::move(pool), std::move(packets))));
    }
}

} // namespace FastTransport::TaskQueue
