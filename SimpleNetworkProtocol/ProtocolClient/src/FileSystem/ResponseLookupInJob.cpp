#include "ResponseLookupInJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() LOGGER() << "[ResponseLookupInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseLookupInJob::ResponseLookupInJob(NotFound notFound)
    : _notFound(notFound)
{
}

ResponseInFuseNetworkJob::Message ResponseLookupInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseLookupInJob::ExecuteResponse");
    TRACER() << "Execute";

    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    reader >> request;

    // Also the reply to mkdir and mknod (see MessageType::ResponseMknod).
    fuse_entry_param entry {};
    if (const int error = ReadEntry(fileTree, entry); error != 0) {
        if (error == ENOENT && _notFound == NotFound::CacheNegative) {
            // inode 0 with a timeout: the kernel caches that the name is missing.
            fuse_entry_param negative {};
            negative.entry_timeout = 1000.0;
            FUSE_ASSERT_REPLY(fuse_reply_entry(FUSE_UNTRACK(request), &negative));
            return {};
        }
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }
    FUSE_ASSERT_REPLY(fuse_reply_entry(FUSE_UNTRACK(request), &entry));

    return {};
}

} // namespace FastTransport::TaskQueue
