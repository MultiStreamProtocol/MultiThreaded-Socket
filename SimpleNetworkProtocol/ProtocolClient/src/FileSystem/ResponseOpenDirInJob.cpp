#include "ResponseOpenDirInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseOpenDirInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseOpenDirInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseOpenDirInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    int error = 0;
    reader >> requestId;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << requestId;

    auto* const request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }

    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);
    if (error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }

    fuse_file_info fileInfo {};
    fileInfo.flags = sent.flags;
    fileInfo.fh = reinterpret_cast<std::uint64_t>(fileTree.GetClientSession().NewFileHandle(FileSystem::RemoteFileId::Invalid, 0)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    reader >> GetFileHandle(&fileInfo).remoteFile;
    fileTree.GetClientSession().NoteFileOpened(GetFileHandle(&fileInfo).remoteFile, { .serverInode = sent.serverInode, .flags = fileInfo.flags, .directory = true });

    FUSE_ASSERT_REPLY(fuse_reply_open(FUSE_UNTRACK(request), &fileInfo));
    return {};
}

} // namespace FastTransport::TaskQueue
