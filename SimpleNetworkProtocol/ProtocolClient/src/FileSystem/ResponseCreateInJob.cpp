#include "ResponseCreateInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "ClientLeaf.hpp"
#include "DirectWrites.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseCreateInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseCreateInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseCreateInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    reader >> requestId;

    TRACER() << "Execute"
             << " request: " << requestId;

    if (TakeLocalAnswer(scheduler, fileTree, requestId)) {
        return GetFreeReadPackets();
    }
    auto request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }

    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);
    fuse_entry_param entry {};
    if (const int error = ReadEntry(fileTree, sent, entry); error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return GetFreeReadPackets();
    }

    fuse_file_info fileInfo {};
    fileInfo.flags = sent.flags;
    fileInfo.fh = reinterpret_cast<std::uint64_t>(fileTree.GetClientSession().NewFileHandle(FileSystem::RemoteFileId::Invalid, 0)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    reader >> GetFileHandle(&fileInfo).remoteFile;
    if (const auto* leaf = ToClientLeaf(entry.ino); leaf != nullptr) {
        GetFileHandle(&fileInfo).failedWritesSeen = leaf->Client().GetFailedWrites();
        fileTree.GetClientSession().NoteFileOpened(GetFileHandle(&fileInfo).remoteFile, { .serverInode = leaf->GetServerInode(), .flags = fileInfo.flags, .directory = false });
    }
    SetDirectWrites(fileInfo);
    ReplyEntry(scheduler, std::move(request), entry, [entry, fileInfo](fuse_req_t req) { return fuse_reply_create(req, &entry, &fileInfo); });

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
