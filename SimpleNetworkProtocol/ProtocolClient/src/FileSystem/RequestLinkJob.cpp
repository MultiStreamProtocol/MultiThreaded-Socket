#include "RequestLinkJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileKind.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestLinkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestLinkJob::RequestLinkJob(fuse_req_t request, fuse_ino_t inode, fuse_ino_t parent, std::string&& name)
    : _request(request)
    , _inode(inode)
    , _parent(parent)
    , _name(std::move(name))
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestLinkJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestLinkJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name;

    fuse_req_t request = _request;
    auto* const leaf = LocalChanges::ToLeaf(GetTree(), _inode);
    auto* const parent = LocalChanges::ToLeaf(GetTree(), _parent);
    const auto entry = LocalChanges::Link(GetTree(), leaf, parent, _name, LocalChanges::Now(), GetChange());
    if (entry) {
        request = nullptr;
        auto& context = GetContext();
        context.Need(*parent);
        context.Need(*leaf);
        // The last place is the new name: see JournalReplay.
        context.places.push_back({
            .inode = leaf->GetServerInode(),
            .parent = LocalChanges::WireInode(*parent),
            .kind = ToFileKind(leaf->GetType()),
            .name = _name,
        });
    } else {
        // One link more, and the times of the directory.
        InvalidateAttributes(GetTree(), _inode);
        InvalidateAttributes(GetTree(), _parent);
        NoteRequestSent();
    }

    KeepNamesOrder(parent, entry.has_value());
    KeepOrder(leaf);
    writer << MessageType::RequestLink;
    writer << WaitForAnswer(request);
    writer << ToServerInode(_inode);
    writer << ToServerInode(_parent);
    writer << _name;
    LogRequest(writer);

    if (entry) {
        TRACER() << "linked on the client" << " request: " << _request;
        WhenSafe([waiting = std::exchange(_request, nullptr), reply = *entry] {
            FUSE_ASSERT_REPLY(fuse_reply_entry(FUSE_UNTRACK(waiting), &reply));
        });
    }
    return {};
}

} // namespace FastTransport::TaskQueue
