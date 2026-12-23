#include "ResponseForgetMultiInJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <sys/types.h>

#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseForgetMultiInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

FuseNetworkJob::Message ResponseForgetMultiInJob::ExecuteMain(std::stop_token /*stop*/, Writer& /*writer*/)
{
    ZoneScopedN("ResponseForgetMultiInJob::ExecuteMain");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    reader >> request;

    TRACER() << "Execute"
             << " request: " << request;

    fuse_reply_none(FUSE_UNTRACK(request));
    return {};
}

} // namespace FastTransport::TaskQueue
