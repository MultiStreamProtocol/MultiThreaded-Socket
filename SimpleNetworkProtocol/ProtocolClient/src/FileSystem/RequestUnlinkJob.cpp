#include "RequestUnlinkJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"
#include "UnsyncedChanges.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestUnlinkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestUnlinkJob::RequestUnlinkJob(fuse_req_t request, fuse_ino_t parent, std::string&& name, bool directory)
    : _request(request)
    , _parent(parent)
    , _name(std::move(name))
    , _directory(directory)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestUnlinkJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestUnlinkJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name
             << " directory: " << _directory;

    // The directory's times and links change, and the links of the file.
    NoteChildUnlinked(_parent, _name);
    InvalidateAttributes(_parent);

    // unlink of a file the client knows: done on the client at once and sent
    // without waiting (eventual consistency). The server applies it before
    // anything the client sends later, and its reply comes without a request
    // and with the parent's server inode: the parent may be gone by then.
    // rmdir waits, the directory may not be empty on the server.
    fuse_req_t request = _request;
    fuse_ino_t replyParent = _parent;
    if (auto* parent = ToClientLeaf(_parent); !_directory && parent != nullptr && parent->FindChild(_name) != nullptr) {
        parent->RemoveChild(_name);
        TRACER() << "unlinked on the client"
                 << " request: " << _request;
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(std::exchange(_request, nullptr)), 0));
        request = nullptr;
        if (GetTree() != nullptr) {
            GetTree()->GetUnsyncedChanges().AddOther();
        }
        replyParent = parent->GetServerInode();
    }

    writer << MessageType::RequestUnlink;
    writer << request;
    writer << replyParent;
    writer << ToServerInode(_parent);
    writer << _name;
    writer << static_cast<std::uint8_t>(_directory ? 1 : 0);

    return {};
}

} // namespace FastTransport::TaskQueue
