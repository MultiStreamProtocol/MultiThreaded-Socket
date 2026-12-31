#include "RequestFsyncJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "ClientLeaf.hpp"
#include "FuseNetworkJob.hpp"
#include "FuseRequestTracker.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestFsyncJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestFsyncJob::RequestFsyncJob(FileSystem::PendingSyncs& pending, std::uint64_t syncId, fuse_ino_t inode, FileHandle* handle, bool dataOnly)
    : _pending(pending)
    , _syncId(syncId)
    , _inode(inode)
    , _handle(handle)
    , _dataOnly(dataOnly)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestFsyncJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestFsyncJob::ExecuteMain");
    TRACER() << "Execute"
             << " sync: " << _syncId;
    if (!_pending.get().NoteSent(_syncId, _inode, _handle)) {
        // It has failed already, and the handle may be closed.
        return {};
    }
    NoteUsed(_inode);

    if (auto* const leaf = LocalChanges::ToLeaf(GetTree(), _inode); leaf != nullptr) {
        leaf->Client().NoteSyncSent(_syncId);
        const bool file = leaf->GetType() == std::filesystem::file_type::regular;
        if (file ? !HurryChanges(*leaf) : !MayOvertakeSince(leaf->Client().GetLastRequest())) {
            // After everything sent before.
            leaf->Client().NoteRequest(GetRequestId());
        } else {
            Overtake();
        }
    }
    writer << MessageType::RequestFsync;
    writer << _syncId;
    writer << _handle->remoteFile;
    writer << _dataOnly;
    writer << std::span<const std::uint64_t>(GetNeededRequests());

    return {};
}

void RequestFsyncJob::OnFailed()
{
    if (auto* const request = _pending.get().Take(_syncId).request; request != nullptr) {
        // The process may be gone by now.
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), EIO));
    }
}

} // namespace FastTransport::TaskQueue
