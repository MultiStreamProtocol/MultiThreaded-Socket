#include "ResponseOpenInJob.hpp"
#include <Tracy.hpp>

#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseOpenInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseOpenInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseOpenInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    int error = 0;
    reader >> request;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << request;

    const auto sent = fileTree.TakeSentRequest(request);
    if (error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }

    fuse_file_info fileInfo {};
    reader >> fileInfo;
    fileInfo.fh = reinterpret_cast<std::uint64_t>(new FileHandle()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast,cppcoreguidelines-owning-memory)
    reader >> GetFileHandle(&fileInfo).remoteFile;
    GetFileHandle(&fileInfo).failedWritesSeen = sent.failedWrites;
    // Close has nothing to report: the kernel need not ask.
    fileInfo.noflush = (fileInfo.flags & O_ACCMODE) == O_RDONLY ? 1 : 0; // NOLINT(hicpp-signed-bitwise)

    FUSE_ASSERT_REPLY(fuse_reply_open(FUSE_UNTRACK(request), &fileInfo));
    return {};
}

} // namespace FastTransport::TaskQueue
