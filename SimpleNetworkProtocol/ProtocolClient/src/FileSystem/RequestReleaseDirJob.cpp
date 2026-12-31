#include "RequestReleaseDirJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <utility>

#include "ClientLeaf.hpp"
#include "FuseNetworkJob.hpp"
#include "FuseRequestTracker.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestReleaseDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestReleaseDirJob::RequestReleaseDirJob(FileSystem::WaitingRequest request, fuse_ino_t inode, FileHandle* handle)
    : _request(std::move(request))
    , _inode(inode)
    , _handle(handle)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestReleaseDirJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReleaseDirJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request;
    NoteUsed(_inode);
    if (GetTree() != nullptr) {
        // The process was killed while it waited for a page.
        for (const auto& wait : GetTree()->GetClientSession().TakeListingWaits(_handle)) {
            FailWaiting(wait.request, EINTR);
        }
    }

    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));
    writer << MessageType::RequestReleaseDir;
    writer << NoWaitingRequest;
    writer << ToServerInode(_inode);
    writer << _handle->remoteFile;
    if (GetTree() != nullptr) {
        GetTree()->GetClientSession().NoteFileClosing(*_handle);
    }

    // The kernel does not use the answer, but it has only a few of these on
    // their way at once: waiting for the server would let creates and opens,
    // which do not wait, run ahead of the closes until the server has no
    // descriptors left. After an unmount nobody takes the reply.
    FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(_request), 0));
    return {};
}

} // namespace FastTransport::TaskQueue
