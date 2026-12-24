#include "RequestFsyncJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "ClientLeaf.hpp"
#include "FuseNetworkJob.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestFsyncJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestFsyncJob::RequestFsyncJob(const FileSystem::PendingSyncs& pending, std::uint64_t syncId, fuse_ino_t inode, FileHandle* handle, bool dataOnly)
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
    if (!_pending.get().Contains(_syncId)) {
        // It has failed already, and the handle may be closed.
        return {};
    }
    NoteUsed(_inode);

    if (auto* const leaf = GetTree() != nullptr ? ToClientLeaf(_inode) : nullptr; leaf != nullptr) {
        leaf->NoteSyncSent(_syncId);
    }

    KeepOrder(LocalChanges::ToLeaf(GetTree(), _inode));
    writer << MessageType::RequestFsync;
    writer << _syncId;
    writer << _inode;
    writer << _handle;
    writer << _handle->remoteFile;
    writer << _dataOnly;

    return {};
}

} // namespace FastTransport::TaskQueue
