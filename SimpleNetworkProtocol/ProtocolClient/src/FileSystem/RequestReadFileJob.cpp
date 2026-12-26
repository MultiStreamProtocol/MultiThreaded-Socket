#include "RequestReadFileJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ITaskScheduler.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestReadFileJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestReadFileJob::RequestReadFileJob(fuse_req_t request, std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t inode, size_t size, off_t offset, off_t skipped, FileSystem::RemoteFileId remoteFile)
    : _request(request)
    , _leaf(std::move(leaf))
    , _inode(inode)
    , _size(size)
    , _offset(offset)
    , _skipped(skipped)
    , _remoteFile(remoteFile)
{
}

FuseNetworkJob::Message RequestReadFileJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReadFileJob::ExecuteMain");
    TRACER() << "Execute"
             << "request: " << _request
             << " inode: " << _inode
             << " size: " << _size
             << " offset: " << _offset
             << " skipped: " << _skipped
             << " remoteFile: " << _remoteFile;

    OvertakeOthers(_leaf.get());
    writer << MessageType::RequestRead;
    writer << WaitForAnswer(_request);
    writer << _inode;
    writer << _size;
    writer << _offset;
    writer << _skipped;
    writer << _remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
