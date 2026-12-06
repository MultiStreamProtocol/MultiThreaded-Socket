#include "ResponseLookupInJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() LOGGER() << "[ResponseLookupInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseLookupInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseLookupInJob::ExecuteResponse");
    TRACER() << "Execute";

    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    reader >> request;

    // Also the reply to mkdir and mknod (see MessageType::RequestMknod).
    fuse_entry_param entry {};
    if (const int error = ReadEntry(fileTree, entry); error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }
    FUSE_ASSERT_REPLY(fuse_reply_entry(FUSE_UNTRACK(request), &entry));

    return {};
}

} // namespace FastTransport::TaskQueue
