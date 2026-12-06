#include "ResponseCreateInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() LOGGER() << "[ResponseCreateInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseCreateInJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseCreateInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    reader >> request;

    TRACER() << "Execute"
             << " request: " << request;

    fuse_entry_param entry {};
    if (const int error = ReadEntry(fileTree, entry); error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return GetFreeReadPackets();
    }

    fuse_file_info fileInfo {};
    reader >> fileInfo;
    fileInfo.fh = reinterpret_cast<std::uint64_t>(new FileHandle()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast,cppcoreguidelines-owning-memory)
    reader >> GetFileHandle(&fileInfo).remoteFile;
    FUSE_ASSERT_REPLY(fuse_reply_create(FUSE_UNTRACK(request), &entry, &fileInfo));

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
