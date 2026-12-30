#include "RequestUnlinkJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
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

    // unlink of a file the client knows: done on the client at once and sent
    // without waiting (eventual consistency). The server applies it before
    // anything the client sends later, and its reply comes without a request
    // and with the parent's server inode: the parent may be gone by then.
    // rmdir waits unless the client knows that the directory is empty.
    fuse_req_t request = _request;
    fuse_ino_t replyParent = _parent;
    auto* const parent = LocalChanges::ToLeaf(GetTree(), _parent);
    const auto known = parent != nullptr ? parent->FindChild(_name) : nullptr;
    const auto leaf = parent != nullptr && LocalChanges::CanChange(GetTree(), parent) ? LocalChanges::FindChangeable(*parent, _name) : nullptr;
    if (leaf != nullptr && (!_directory || (leaf->Directory().ChildrenKnown() && leaf->GetChildren().empty()))) {
        const auto now = LocalChanges::Now();
        auto attributes = leaf->Client().GetCachedStat(_parent);
        parent->RemoveChild(_name);
        if (attributes && !_directory && attributes->st_nlink > 1) {
            // Another name of it is left.
            --attributes->st_nlink;
            attributes->st_ctim = now;
            leaf->Client().SetAttributesLocally(*attributes);
        }
        leaf->Client().NoteRemoved(_directory);
        parent->Directory().NoteMissing(_name);
        parent->Client().NoteOwnChange(now, true, _directory ? -1 : 0);
        auto& change = GetChange();
        change.kind = LocalChange::Kind::Remove;
        change.leaf = leaf;
        change.parent = parent->shared_from_this();
        change.name = _name;
        LocalChanges::Begin(*GetTree(), change);
        TRACER() << "unlinked on the client"
                 << " request: " << _request;
        GetContext().Need(*parent);
        request = nullptr;
        replyParent = LocalChanges::WireInode(*parent);
    } else {
        // The directory's times and links change, and the links of the file.
        NoteChildUnlinked(_parent, _name);
        InvalidateAttributes(GetTree(), _parent);
    }

    KeepNamesOrder(parent, request == nullptr);
    KeepOrder(known.get());
    writer << MessageType::RequestUnlink;
    writer << WaitForAnswer(request);
    writer << replyParent;
    writer << ToServerInode(_parent);
    writer << _name;
    writer << static_cast<std::uint8_t>(_directory ? 1 : 0);
    LogRequest(writer);
    if (request == nullptr && _request != nullptr) {
        auto* const waiting = std::exchange(_request, nullptr);
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(waiting), 0));
    }

    return {};
}

} // namespace FastTransport::TaskQueue
