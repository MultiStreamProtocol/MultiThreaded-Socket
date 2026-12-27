#include "RequestSetAttrJob.hpp"

#include <Tracy.hpp>
#include <optional>

#include <cstdint>
#include <ctime>
#include <fuse3/fuse_lowlevel.h>
#include <sys/stat.h>

#include "ClientLeaf.hpp"
#include "FileAttributes.hpp"
#include "FileCache/ResizeLeafCacheJob.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"
#include "SetAttrFlags.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestSetAttrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    // The times the kernel's writeback cache keeps for a written file: it
    // sends them before close, on fsync and on its writeback timer, most of
    // all setattr requests. utimensat(2) and touch also set the access time
    // or ask for the current time, and stay synchronous.
    constexpr int KernelTimes = FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_CTIME; // NOLINT(bugprone-signed-bitwise)

    // `toSet` goes to the server as FUSE gave it.
    static_assert(SetAttr::Mode == FUSE_SET_ATTR_MODE);
    static_assert(SetAttr::Uid == FUSE_SET_ATTR_UID);
    static_assert(SetAttr::Gid == FUSE_SET_ATTR_GID);
    static_assert(SetAttr::Size == FUSE_SET_ATTR_SIZE);
    static_assert(SetAttr::Atime == FUSE_SET_ATTR_ATIME);
    static_assert(SetAttr::Mtime == FUSE_SET_ATTR_MTIME);
    static_assert(SetAttr::AtimeNow == FUSE_SET_ATTR_ATIME_NOW);
    static_assert(SetAttr::MtimeNow == FUSE_SET_ATTR_MTIME_NOW);
} // namespace

RequestSetAttrJob::RequestSetAttrJob(fuse_req_t request, fuse_ino_t inode, const struct stat& attr, int toSet, FileSystem::RemoteFileId remoteFile, ITaskScheduler* scheduler)
    : _request(request)
    , _inode(inode)
    , _attr(attr)
    , _toSet(toSet)
    , _remoteFile(remoteFile)
    , _scheduler(scheduler)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestSetAttrJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestSetAttrJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " toSet: " << _toSet;
    NoteUsed(_inode);

    if (_inode != FUSE_ROOT_ID) {
        auto& leaf = *reinterpret_cast<FileSystem::Leaf*>(_inode); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
        if (SetTimesLocally(leaf)) {
            return {};
        }
        // Times set on the client before go with this request.
        const FileSystem::PendingTimes pending = leaf.Client().TakePendingTimes();
        if (pending.hasAtime && (_toSet & (FUSE_SET_ATTR_ATIME | FUSE_SET_ATTR_ATIME_NOW)) == 0) { // NOLINT(bugprone-signed-bitwise)
            _toSet |= FUSE_SET_ATTR_ATIME; // NOLINT(bugprone-signed-bitwise)
            _attr.st_atim = pending.atime;
        }
        if (pending.hasMtime && (_toSet & (FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_MTIME_NOW)) == 0) { // NOLINT(bugprone-signed-bitwise)
            _toSet |= FUSE_SET_ATTR_MTIME; // NOLINT(bugprone-signed-bitwise)
            _attr.st_mtim = pending.mtime;
        }
        SetLocally(leaf);
    }

    // The reply takes a new size of the file for this truncate's result
    // (BlockCache::Truncate), if it is one.
    const bool truncates = (_toSet & FUSE_SET_ATTR_SIZE) != 0; // NOLINT(bugprone-signed-bitwise)
    if (!_localReply) {
        NoteSetAttrSent(truncates ? std::optional(static_cast<std::uintmax_t>(_attr.st_size)) : std::nullopt,
            truncates || (_toSet & (FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_MTIME_NOW)) != 0); // NOLINT(bugprone-signed-bitwise)
    }
    auto* const leaf = LocalChanges::ToLeaf(GetTree(), _inode);
    if (leaf != nullptr && leaf->GetType() == std::filesystem::file_type::regular) {
        KeepFileOrder(*leaf);
        if (truncates) {
            GetChange().written = leaf->shared_from_this();
        }
    } else {
        KeepOrder(leaf);
    }
    // Whether the server may reach what is in a directory depends on these.
    constexpr int Access = FUSE_SET_ATTR_MODE | FUSE_SET_ATTR_UID | FUSE_SET_ATTR_GID; // NOLINT(bugprone-signed-bitwise)
    if (leaf != nullptr && (_toSet & Access) != 0 && leaf->GetType() == std::filesystem::file_type::directory) { // NOLINT(bugprone-signed-bitwise)
        GetTree()->GetClientSession().GetRequestOrder().NoteBarrier(GetRequestId());
    }
    writer << MessageType::RequestSetAttr;
    writer << WaitForAnswer(_localReply ? nullptr : _request);
    writer << _inode;
    writer << ToServerInode(_inode);
    writer << _remoteFile;
    writer << _toSet;
    writer << _attr.st_mode;
    writer << _attr.st_uid;
    writer << _attr.st_gid;
    writer << _attr.st_size;
    writer << _attr.st_atim;
    writer << _attr.st_mtim;
    LogRequest(writer);
    if (_localReply) {
        ReplyLocally(*_localReply);
    }

    return {};
}

void RequestSetAttrJob::SetLocally(FileSystem::Leaf& leaf)
{
    // NOLINTBEGIN(bugprone-signed-bitwise)
    auto attr = leaf.Client().GetCachedStat(_inode);
    const bool truncates = (_toSet & FUSE_SET_ATTR_SIZE) != 0;
    if (!attr || !LocalChanges::CanSetAttributes(GetTree(), leaf, *attr) || (truncates && (_scheduler == nullptr || !S_ISREG(attr->st_mode)))) {
        return;
    }
    // The server's kernel may clear these bits, or refuse them.
    constexpr mode_t SpecialBits = S_ISUID | S_ISGID;
    if ((attr->st_mode & SpecialBits) != 0 || ((_toSet & FUSE_SET_ATTR_MODE) != 0 && (_attr.st_mode & SpecialBits) != 0)) {
        return;
    }
    const bool newOwner = ((_toSet & FUSE_SET_ATTR_UID) != 0 && _attr.st_uid != attr->st_uid) || ((_toSet & FUSE_SET_ATTR_GID) != 0 && _attr.st_gid != attr->st_gid);
    if (const auto& server = GetTree()->GetClientSession().GetServerIdentity(); newOwner && (!server || server->uid != 0)) {
        return;
    }

    // The same times on both sides.
    const timespec now = LocalChanges::Now();
    if ((_toSet & FUSE_SET_ATTR_ATIME_NOW) != 0) {
        _attr.st_atim = now;
        _toSet = (_toSet & ~FUSE_SET_ATTR_ATIME_NOW) | FUSE_SET_ATTR_ATIME;
    }
    if ((_toSet & FUSE_SET_ATTR_MTIME_NOW) != 0 || (truncates && (_toSet & FUSE_SET_ATTR_MTIME) == 0)) {
        _attr.st_mtim = now;
        _toSet = (_toSet & ~FUSE_SET_ATTR_MTIME_NOW) | FUSE_SET_ATTR_MTIME;
    }
    if ((_toSet & FUSE_SET_ATTR_MODE) != 0) {
        attr->st_mode = (attr->st_mode & S_IFMT) | (_attr.st_mode & ~S_IFMT);
    }
    if ((_toSet & FUSE_SET_ATTR_UID) != 0) {
        attr->st_uid = _attr.st_uid;
    }
    if ((_toSet & FUSE_SET_ATTR_GID) != 0) {
        attr->st_gid = _attr.st_gid;
    }
    if ((_toSet & FUSE_SET_ATTR_ATIME) != 0) {
        attr->st_atim = _attr.st_atim;
    }
    if ((_toSet & FUSE_SET_ATTR_MTIME) != 0) {
        attr->st_mtim = _attr.st_mtim;
    }
    if (truncates) {
        attr->st_size = _attr.st_size;
        leaf.Client().NoteTruncateSent(static_cast<std::uintmax_t>(_attr.st_size));
    }
    // NOLINTEND(bugprone-signed-bitwise)
    attr->st_ctim = now;
    leaf.Client().SetAttributesLocally(*attr);

    auto& change = GetChange();
    change.kind = LocalChange::Kind::SetAttributes;
    change.leaf = leaf.shared_from_this();
    change.truncates = truncates;
    LocalChanges::Begin(*GetTree(), change);

    TRACER() << "set on the client"
             << " request: " << _request;
    GetContext().Need(leaf);
    _localReply = LocalReply { .attr = *attr, .leaf = truncates ? change.leaf : nullptr };
}

void RequestSetAttrJob::ReplyLocally(const LocalReply& local)
{
    const auto reply = [stbuf = local.attr, timeout = GetTree()->GetKernelTimeout()](fuse_req_t request) { return fuse_reply_attr(request, &stbuf, timeout); };
    if (local.leaf != nullptr) {
        // The kernel must not read the old data after the reply.
        auto replyWhenSafe = [gate = GetGate(), reply](fuse_req_t request) {
            gate([reply, request] { FUSE_ASSERT_REPLY(reply(request)); });
            return 0;
        };
        _scheduler->Schedule(std::make_unique<ResizeLeafCacheJob>(local.leaf, _inode, static_cast<std::uintmax_t>(_attr.st_size), ResizeLeafCacheJob::OwnTruncate {}, std::exchange(_request, nullptr), std::move(replyWhenSafe)));
    } else {
        WhenSafe([reply, waiting = std::exchange(_request, nullptr)] { FUSE_ASSERT_REPLY(reply(FUSE_UNTRACK(waiting))); });
    }
}

bool RequestSetAttrJob::SetTimesLocally(FileSystem::Leaf& leaf)
{
    if (_toSet != KernelTimes) {
        return false;
    }
    const auto known = leaf.Client().GetCachedStat(_inode);
    if (!known || !S_ISREG(known->st_mode)) { // NOLINT(bugprone-signed-bitwise)
        return false;
    }

    leaf.Client().SetTimesLocally(nullptr, &_attr.st_mtim, _attr.st_ctim);
    struct stat reply = *known;
    reply.st_mtim = _attr.st_mtim;
    reply.st_ctim = _attr.st_ctim;
    TRACER() << "times set on the client"
             << " request: " << _request;
    FUSE_ASSERT_REPLY(fuse_reply_attr(FUSE_UNTRACK(_request), &reply, 1.0));
    return true;
}

} // namespace FastTransport::TaskQueue
