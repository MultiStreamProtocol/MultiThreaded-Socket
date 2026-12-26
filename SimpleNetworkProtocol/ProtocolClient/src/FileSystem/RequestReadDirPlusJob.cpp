#include "RequestReadDirPlusJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestReadDirPlusJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestReadDirPlusJob::RequestReadDirPlusJob(fuse_req_t request, fuse_ino_t inode, size_t size, off_t off, FileSystem::RemoteFileId remoteFile)
    : _request(request)
    , _inode(inode)
    , _size(size)
    , _off(off)
    , _remoteFile(remoteFile)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestReadDirPlusJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReadDirPlusJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request;
    NoteUsed(_inode);

    NoteRequestSent();
    if (GetTree() != nullptr) {
        GetTree()->GetClientSession().NoteListingSent(GetRequestId(), _off);
    }
    // The files in it may still be changed by what it overtakes
    // (ResponseReadDirPlusInJob).
    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));
    if (Overtakes()) {
        GetTree()->GetClientSession().NoteOvertakes(GetRequestId());
    }
    writer << MessageType::RequestReadDirPlus;
    writer << WaitForAnswer(_request);
    writer << _inode;
    writer << ToServerInode(_inode);
    writer << _size;
    writer << _off;
    writer << _remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
