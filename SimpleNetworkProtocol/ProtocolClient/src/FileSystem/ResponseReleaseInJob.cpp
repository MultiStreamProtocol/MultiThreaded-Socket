#include "ResponseReleaseInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ResponseInFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReleaseInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseReleaseInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseReleaseInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    int error = 0;
    FileHandle* handle = nullptr; // NOLINT(misc-const-correctness)
    reader >> requestId;
    reader >> error;
    reader >> handle;

    TRACER() << "Execute"
             << " request: " << requestId;

    // Release is final from the kernel's point of view: it never retries,
    // so the client-side handle is freed even when the server reports an
    // error (e.g. EBADF for an unknown remote handle).
    if (handle != nullptr) {
        fileTree.GetClientSession().NoteFileReleased(handle->remoteFile);
        fileTree.GetClientSession().DeleteFileHandle(handle);
    }

    // The kernel has its reply already (RequestReleaseJob).
    if (requestId != NoWaitingRequest) {
        if (auto* const request = TakeRequest(scheduler, requestId); request != nullptr) {
            FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), error));
        }
    }

    return {};
}

} // namespace FastTransport::TaskQueue
