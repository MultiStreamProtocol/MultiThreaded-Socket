#include "RequestGetAttrJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "FuseNetworkJob.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestGetAttrJob] " // NOLINT(cppcoreguidelines-macro-usage)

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
    NoteUsed(_inode);

    // The attributes the client keeps stay current: the client drops them
    // when it changes the file on the server, and so does a notification of
    // a change made by someone else. The root's too: if the kernel checks the
    // permissions (default_permissions), it asks for them on the way to any file,
    // and that must not wait for the server.
    if (const auto* leaf = LocalChanges::ToLeaf(GetTree(), _inode); leaf != nullptr) {
        auto reply = leaf->Client().GetCachedStat(_inode);
        if (!reply) {
            reply = leaf->Client().GetListedStat(_inode);
        }
        if (reply) {
            TRACER() << "Reply from the client cache"
                     << " request: " << _request;
            FUSE_ASSERT_REPLY(fuse_reply_attr(FUSE_UNTRACK(_request), &reply.value(), 1.0));
            return {};
        }
    }

    // The server cannot tell the attributes of a directory the client removed.
    // Whoever is still in it can go on, as on a local file system.
    if (const auto* leaf = LocalChanges::ToLeaf(GetTree(), _inode); leaf != nullptr && leaf->Client().IsRemoved()) {
        if (const auto reply = leaf->Client().GetRemovedStat(_inode); reply) {
            TRACER() << "Reply for a removed directory"
                     << " request: " << _request;
            FUSE_ASSERT_REPLY(fuse_reply_attr(FUSE_UNTRACK(_request), &reply.value(), 1.0));
            return {};
        }
    }

    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));
    NoteRequestSent();
    if (GetTree() != nullptr) {
        GetTree()->GetClientSession().NoteGetAttrSent(GetRequestId(), _inode);
    }
    writer << MessageType::RequestGetAttr;
    writer << WaitForAnswer(_request);
    writer << _inode;
    writer << ToServerInode(_inode);
    writer << _remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
