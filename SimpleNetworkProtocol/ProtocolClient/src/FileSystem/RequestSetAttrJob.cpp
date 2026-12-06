#include "RequestSetAttrJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <sys/stat.h>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() LOGGER() << "[RequestSetAttrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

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

} // namespace FastTransport::TaskQueue
