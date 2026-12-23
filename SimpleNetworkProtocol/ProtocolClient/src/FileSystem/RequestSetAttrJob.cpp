#include "RequestSetAttrJob.hpp"

#include <Tracy.hpp>
#include <optional>

#include <cstdint>
#include <ctime>
#include <fuse3/fuse_lowlevel.h>
#include <sys/stat.h>

#include "ClientLeaf.hpp"
#include "FileAttributes.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestSetAttrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    // The times the kernel's writeback cache keeps for a written file: it
    // sends them before close, on fsync and on its writeback timer, most of
    // all setattr requests. utimensat(2) and touch also set the access time
    // or ask for the current time, and stay synchronous.
    constexpr int KernelTimes = FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_CTIME; // NOLINT(hicpp-signed-bitwise)
} // namespace

RequestSetAttrJob::RequestSetAttrJob(fuse_req_t request, fuse_ino_t inode, const struct stat& attr, int toSet, FileSystem::RemoteFileId remoteFile)
    : _request(request)
    , _inode(inode)
    , _attr(attr)
    , _toSet(toSet)
    , _remoteFile(remoteFile)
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
        const FileSystem::PendingTimes pending = leaf.TakePendingTimes();
        if (pending.hasAtime && (_toSet & (FUSE_SET_ATTR_ATIME | FUSE_SET_ATTR_ATIME_NOW)) == 0) { // NOLINT(hicpp-signed-bitwise)
            _toSet |= FUSE_SET_ATTR_ATIME; // NOLINT(hicpp-signed-bitwise)
            _attr.st_atim = pending.atime;
        }
        if (pending.hasMtime && (_toSet & (FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_MTIME_NOW)) == 0) { // NOLINT(hicpp-signed-bitwise)
            _toSet |= FUSE_SET_ATTR_MTIME; // NOLINT(hicpp-signed-bitwise)
            _attr.st_mtim = pending.mtime;
        }
    }

    // The reply takes a new size of the file for this truncate's result
    // (Leaf::Truncate), if it is one.
    const bool truncates = (_toSet & FUSE_SET_ATTR_SIZE) != 0; // NOLINT(hicpp-signed-bitwise)
    NoteSetAttrSent(_request, truncates ? std::optional(static_cast<std::uintmax_t>(_attr.st_size)) : std::nullopt,
        truncates || (_toSet & (FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_MTIME_NOW)) != 0); // NOLINT(hicpp-signed-bitwise)
    writer << MessageType::RequestSetAttr;
    writer << _request;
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

    return {};
}

bool RequestSetAttrJob::SetTimesLocally(FileSystem::Leaf& leaf)
{
    if (_toSet != KernelTimes) {
        return false;
    }
    const auto known = leaf.GetCachedStat(_inode);
    if (!known || !S_ISREG(known->st_mode)) { // NOLINT(hicpp-signed-bitwise)
        return false;
    }

    leaf.SetTimesLocally(nullptr, &_attr.st_mtim, _attr.st_ctim);
    struct stat reply = *known;
    reply.st_mtim = _attr.st_mtim;
    reply.st_ctim = _attr.st_ctim;
    TRACER() << "times set on the client"
             << " request: " << _request;
    FUSE_ASSERT_REPLY(fuse_reply_attr(FUSE_UNTRACK(_request), &reply, 1.0));
    return true;
}

} // namespace FastTransport::TaskQueue
