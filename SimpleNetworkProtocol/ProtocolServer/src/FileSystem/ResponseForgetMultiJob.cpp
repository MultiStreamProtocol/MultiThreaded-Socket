#include "ResponseForgetMultiJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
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
    fuse_req_t request = nullptr;
    std::vector<fuse_forget_data> forgets;
    reader >> request;
    reader >> forgets;

    TRACER() << "Execute"
             << " request: " << request;

    for (const auto& forget : forgets) {
        fileTree.GetServerFiles().ReleaseReferences(GetLeaf(forget.ino, fileTree), forget.nlookup);
    }

    // The client ends forgets itself and sends them without a request.
    if (request != nullptr) {
        writer << MessageType::ResponseForgetMulti;
        writer << request;
    }

    return {};
}

} // namespace FastTransport::TaskQueue
