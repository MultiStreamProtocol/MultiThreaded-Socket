#include "RequestMknodJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestMknodJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestMknodJob::RequestMknodJob(fuse_req_t request, fuse_ino_t parent, std::string&& name, const Params& params)
    : _request(request)
    , _parent(parent)
    , _name(std::move(name))
    , _params(params)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestMknodJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestMknodJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name
             << " mode: " << _params.mode;

    // A new entry changes the directory's times (and links, for mkdir).
    InvalidateAttributes(_parent);

    writer << MessageType::RequestMknod;
    writer << _request;
    writer << ToServerInode(_parent);
    writer << _name;
    writer << _params.mode;
    writer << _params.rdev;
    writer << _params.uid;
    writer << _params.gid;

    return {};
}

} // namespace FastTransport::TaskQueue
