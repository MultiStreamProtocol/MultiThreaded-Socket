#include "RequestReadlinkJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestReadlinkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestReadlinkJob::RequestReadlinkJob(FileSystem::WaitingRequest request, fuse_ino_t inode)
    : _request(std::move(request))
    , _inode(inode)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestReadlinkJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReadlinkJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request;
    NoteUsed(_inode);
    auto* const leaf = LocalChanges::ToLeaf(GetTree(), _inode);
    if (const auto* const target = leaf != nullptr ? leaf->Client().GetLinkTarget() : nullptr; target != nullptr) {
        FUSE_ASSERT_REPLY(fuse_reply_readlink(FUSE_UNTRACK(_request), target->c_str()));
        return {};
    }

    OvertakeOthers(leaf);
    NoteRequestSent();
    NoteInodeSent(_inode);
    writer << MessageType::RequestReadlink;
    writer << WaitForAnswer(std::move(_request));
    writer << ToServerInode(_inode);

    return {};
}

} // namespace FastTransport::TaskQueue
