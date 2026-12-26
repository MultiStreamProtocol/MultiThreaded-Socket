#include "ResponseLookupJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>

#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseLookupJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseLookupJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseLookupJob::ExecuteResponse");
    TRACER() << "Execute";
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    fuse_ino_t parentId = 0;
    std::string name;
    reader >> requestId;
    reader >> parentId;
    reader >> name;

    TRACER() << "Execute"
             << " request: " << requestId;

    Leaf& parent = GetLeaf(parentId, fileTree);

    writer << MessageType::ResponseLookup;
    writer << requestId;
    writer << parentId;
    writer << name;
    WriteEntry(writer, parent, name, false, 0);

    return {};
}

} // namespace FastTransport::TaskQueue
