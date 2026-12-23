#include "RequestCreateJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestCreateJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestCreateJob::RequestCreateJob(fuse_req_t request, fuse_ino_t parent, std::string&& name, const fuse_file_info& fileInfo, const Params& params)
    : _request(request)
    , _parent(parent)
    , _name(std::move(name))
    , _fileInfo(fileInfo)
    , _params(params)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestCreateJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestCreateJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name
             << " mode: " << _params.mode;

    // A new entry changes the directory's times.
    InvalidateAttributes(_parent);

    writer << MessageType::RequestCreate;
    writer << _request;
    writer << ToServerInode(_parent);
    writer << _name;
    writer << _fileInfo;
    writer << _params.mode;
    writer << _params.uid;
    writer << _params.gid;

    return {};
}

} // namespace FastTransport::TaskQueue
