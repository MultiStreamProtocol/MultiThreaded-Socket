#include "RequestRenameJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <cstdio>
#include <fuse3/fuse_lowlevel.h>
#include <utility>

#include "ClientLeaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestRenameJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestRenameJob::RequestRenameJob(fuse_req_t request, Names&& names, std::uint32_t flags)
    : _request(request)
    , _names(std::move(names))
    , _flags(flags)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestRenameJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestRenameJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _names.name
             << " newName: " << _names.newName
             << " flags: " << _flags;

    // Both directories, the moved entry and the one it replaces change.
    InvalidateChildAttributes(_names.parent, _names.name);
    if ((_flags & RENAME_EXCHANGE) != 0U) {
        InvalidateChildAttributes(_names.newParent, _names.newName);
    } else {
        NoteChildUnlinked(_names.newParent, _names.newName);
    }
    InvalidateAttributes(_names.parent);
    InvalidateAttributes(_names.newParent);

    writer << MessageType::RequestRename;
    writer << _request;
    writer << _names.parent;
    writer << ToServerInode(_names.parent);
    writer << _names.name;
    writer << _names.newParent;
    writer << ToServerInode(_names.newParent);
    writer << _names.newName;
    writer << _flags;

    return {};
}

} // namespace FastTransport::TaskQueue
