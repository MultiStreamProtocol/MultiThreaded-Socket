#include "ResponseGetXattrInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>

#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseGetXattrInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseGetXattrInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& /*fileTree*/)
{
    ZoneScopedN("ResponseGetXattrInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    int error = 0;
    reader >> requestId;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << requestId
             << " error: " << error;

    auto* const request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }

    if (error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }

    std::uint8_t sizeOnly = 0;
    reader >> sizeOnly;
    if (sizeOnly != 0) {
        std::uint64_t size = 0;
        reader >> size;
        FUSE_ASSERT_REPLY(fuse_reply_xattr(FUSE_UNTRACK(request), size));
        return {};
    }
    std::string value;
    reader >> value;
    FUSE_ASSERT_REPLY(fuse_reply_buf(FUSE_UNTRACK(request), value.data(), value.size()));
    return {};
}

} // namespace FastTransport::TaskQueue
