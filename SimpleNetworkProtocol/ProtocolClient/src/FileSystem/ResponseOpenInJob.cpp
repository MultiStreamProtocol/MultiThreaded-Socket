#include "ResponseOpenInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "DirectWrites.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseOpenInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseOpenInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseOpenInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    int error = 0;
    reader >> requestId;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << requestId;

    if (requestId == NoWaitingRequest) {
        // The application did not wait for this open (RequestOpenJob), and it
        // failed. Its reads, writes and fsync get the error.
        std::uint64_t serverInode = 0;
        reader >> serverInode;
        LOGGER() << "[ResponseOpenInJob] " << "the server refused an open the application was told succeeded"
                 << " server inode: " << serverInode
                 << " error: " << error;
        if (const auto leaf = fileTree.FindLeafByServerInode(serverInode); leaf != nullptr) {
            leaf->Client().NoteOpenRefused();
            leaf->Client().InvalidateAttributes();
        }
        return {};
    }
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
    GetFileHandle(&fileInfo).failedWritesSeen = sent.failedWrites;
    fileTree.GetClientSession().NoteFileOpened(GetFileHandle(&fileInfo).remoteFile, { .serverInode = sent.serverInode, .flags = fileInfo.flags, .directory = false });
    // Close has nothing to report: the kernel need not ask.
    fileInfo.noflush = (fileInfo.flags & O_ACCMODE) == O_RDONLY ? 1 : 0; // NOLINT(bugprone-signed-bitwise)
    SetDirectWrites(fileInfo);

    FUSE_ASSERT_REPLY(fuse_reply_open(FUSE_UNTRACK(request), &fileInfo));
    return {};
}

} // namespace FastTransport::TaskQueue
