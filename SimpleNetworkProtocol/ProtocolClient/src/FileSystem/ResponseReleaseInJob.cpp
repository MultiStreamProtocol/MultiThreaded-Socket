#include "ResponseReleaseInJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FuseRequestTracker.hpp"
#include "Logger.hpp"
#include "ResponseInFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReleaseInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseReleaseInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& /*fileTree*/)
{
    ZoneScopedN("ResponseReleaseInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    int error = 0;
    FileHandle* handle = nullptr; // NOLINT(misc-const-correctness)
    reader >> request;
    reader >> error;
    reader >> handle;

    TRACER() << "Execute"
             << " request: " << request;

    // Release is final from the kernel's point of view: it never retries,
    // so the client-side handle is freed even when the server reports an
    // error (e.g. EBADF for an unknown remote handle).
    delete handle; // NOLINT(cppcoreguidelines-owning-memory)

    // The kernel sends release asynchronously after close(), so nothing keeps
    // the mount busy while it round-trips to the server: the filesystem may
    // already be unmounted and the reply then fails with -ENOENT.
    FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), error));

    return {};
}

} // namespace FastTransport::TaskQueue
