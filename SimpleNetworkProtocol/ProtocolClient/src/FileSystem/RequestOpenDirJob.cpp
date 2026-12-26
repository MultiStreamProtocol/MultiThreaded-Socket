#include "RequestOpenDirJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestOpenDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestOpenDirJob::RequestOpenDirJob(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo)
    : _request(request)
    , _inode(inode)
    , _fileInfo(*fileInfo)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestOpenDirJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestOpenDirJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " inode: " << _inode
             << " fileInfo: " << &_fileInfo;
    NoteUsed(_inode);

    if (GetTree() != nullptr) {
        GetTree()->GetClientSession().NoteOpenSent(GetRequestId(), 0, ToServerInode(_inode));
        GetTree()->GetClientSession().NoteOpenFlags(GetRequestId(), _fileInfo.flags);
    }
    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));
    writer << MessageType::RequestOpenDir;
    writer << WaitForAnswer(_request);
    writer << ToServerInode(_inode);

    return {};
}

} // namespace FastTransport::TaskQueue
