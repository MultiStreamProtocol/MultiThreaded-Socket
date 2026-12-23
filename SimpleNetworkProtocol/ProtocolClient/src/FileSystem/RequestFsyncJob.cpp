#include "RequestFsyncJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "ClientLeaf.hpp"
#include "FuseNetworkJob.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestFsyncJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestFsyncJob::RequestFsyncJob(fuse_req_t request, fuse_ino_t inode, FileHandle* handle, bool dataOnly)
    : _request(request)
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
             << " request: " << _request;
    NoteUsed(_inode);

    writer << MessageType::RequestFsync;
    writer << _request;
    writer << _inode;
    writer << _handle;
    writer << _handle->remoteFile;
    writer << _dataOnly;

    return {};
}

} // namespace FastTransport::TaskQueue
