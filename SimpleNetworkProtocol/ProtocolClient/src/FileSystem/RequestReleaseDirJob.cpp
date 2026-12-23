#include "RequestReleaseDirJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "FuseNetworkJob.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestReleaseDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestReleaseDirJob::RequestReleaseDirJob(fuse_req_t request, fuse_ino_t inode, FileHandle* handle)
    : _request(request)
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

    writer << MessageType::RequestReleaseDir;
    writer << _request;
    writer << ToServerInode(_inode);
    writer << _handle->remoteFile;
    writer << _handle;

    return {};
}

} // namespace FastTransport::TaskQueue
