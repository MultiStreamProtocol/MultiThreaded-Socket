#include "RequestMknodJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "PayloadSize.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestMknodJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestMknodJob::RequestMknodJob(fuse_req_t request, fuse_ino_t parent, std::string&& name, const Params& params, std::string linkTarget)
    : _request(request)
    , _parent(parent)
    , _name(std::move(name))
    , _params(params)
    , _linkTarget(std::move(linkTarget))
{
    TRACER() << "Create";
}

std::size_t RequestMknodJob::GetWriterPacketsNeeded() const
{
    constexpr std::size_t Fixed = 256;
    return ((Fixed + _name.size() + _linkTarget.size()) / Protocol::DefaultPayloadSize) + 1;
}

FuseNetworkJob::Message RequestMknodJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestMknodJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name
             << " mode: " << _params.mode;

    const timespec now = LocalChanges::Now();
    std::uint64_t newInode = 0;
    fuse_req_t request = _request;
    const auto entry = LocalChanges::Create(GetTree(), _parent, { .name = _name, .mode = _params.mode, .uid = _params.uid, .gid = _params.gid, .linkTarget = _linkTarget }, now, GetChange());
    if (entry) {
        newInode = GetChange().leaf->GetServerInode();
        request = nullptr;
        GetContext().Need(*GetChange().parent);
        GetContext().createdInode = newInode;
    } else {
        // A new entry changes the directory's times (and links, for mkdir).
        InvalidateAttributes(GetTree(), _parent);
        newInode = GetTree() != nullptr ? GetTree()->GetClientSession().NewClientInode() : 0;
    }

    NoteCreates(LocalChanges::ToLeaf(GetTree(), _parent), GetChange().leaf.get());
    writer << MessageType::RequestMknod;
    writer << WaitForAnswer(request);
    writer << ToServerInode(_parent);
    writer << _name;
    writer << _params.mode;
    writer << _params.rdev;
    writer << _params.uid;
    writer << _params.gid;
    writer << newInode;
    writer << now;
    writer << _linkTarget;
    LogRequest(writer);

    if (entry) {
        TRACER() << "created on the client" << " request: " << _request;
        auto* const waiting = std::exchange(_request, nullptr);
        FUSE_ASSERT_REPLY(fuse_reply_entry(FUSE_UNTRACK(waiting), &*entry));
    }

    return {};
}

} // namespace FastTransport::TaskQueue
