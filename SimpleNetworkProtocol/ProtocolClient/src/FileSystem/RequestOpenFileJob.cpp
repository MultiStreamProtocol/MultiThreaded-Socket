#include "RequestOpenJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestOpenJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestOpenJob::RequestOpenJob(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo)
    : _request(request)
    , _inode(inode)
    , _fileInfo(*fileInfo)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestOpenJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestOpenJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " inode: " << _inode
             << " fileInfo: " << &_fileInfo;
    NoteUsed(_inode);
    if (const auto* leaf = ToClientLeaf(_inode); leaf != nullptr && GetTree() != nullptr) {
        GetTree()->NoteOpenSent(_request, leaf->GetFailedWrites());
    }

    writer << MessageType::RequestOpen;
    writer << _request;
    writer << ToServerInode(_inode);
    writer << _fileInfo;

    return {};
}

} // namespace FastTransport::TaskQueue
