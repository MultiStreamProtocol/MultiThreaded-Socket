#include "RequestReadDirJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <utility>

#include "FuseNetworkJob.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestReadDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestReadDirJob::RequestReadDirJob(FileSystem::WaitingRequest request, fuse_ino_t inode, size_t size, off_t off, FileSystem::RemoteFileId remoteFile)
    : _request(std::move(request))
    , _inode(inode)
    , _size(size)
    , _off(off)
    , _remoteFile(remoteFile)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestReadDirJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReadDirJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request;

    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));
    writer << MessageType::RequestReadDir;
    writer << WaitForAnswer(std::move(_request));
    writer << ToServerInode(_inode);
    writer << _size;
    writer << _off;
    writer << _remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
