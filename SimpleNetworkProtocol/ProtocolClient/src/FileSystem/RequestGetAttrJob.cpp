#include "RequestGetAttrJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() LOGGER() << "[RequestGetAttrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestGetAttrJob::RequestGetAttrJob(fuse_req_t request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile)
    : _request(request)
    , _inode(inode)
    , _remoteFile(remoteFile)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestGetAttrJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestGetAttrJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request;

    writer << MessageType::RequestGetAttr;
    writer << _request;
    writer << _inode;
    writer << ToServerInode(_inode);
    writer << _remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
