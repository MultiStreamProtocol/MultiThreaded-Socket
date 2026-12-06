#include "RequestUnlinkJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() LOGGER() << "[RequestUnlinkJob] " // NOLINT(cppcoreguidelines-macro-usage)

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

    writer << MessageType::RequestUnlink;
    writer << _request;
    writer << _parent;
    writer << ToServerInode(_parent);
    writer << _name;
    writer << static_cast<std::uint8_t>(_directory ? 1 : 0);

    return {};
}

} // namespace FastTransport::TaskQueue
