#include "ResponseForgetMultiJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <stop_token>
#include <sys/stat.h>
#include <vector>

#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseForgetMultiJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseForgetMultiJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseForgetMultiJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::vector<FileTree::ServerForget> forgets;
    reader >> requestId;
    reader >> forgets;

    TRACER() << "Execute"
             << " request: " << requestId;

    for (const auto& forget : forgets) {
        fileTree.GetServerFiles().ReleaseReferences(GetLeaf(forget.serverInode, fileTree), forget.nlookup);
    }

    // The client ends forgets itself and sends them without a request.
    if (requestId != NoWaitingRequest) {
        writer << MessageType::ResponseForgetMulti;
        writer << requestId;
    }

    return {};
}

} // namespace FastTransport::TaskQueue
