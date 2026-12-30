#include "ResponseReadFileInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/types.h>

#include "ApplyBlockCacheJob.hpp"
#include "EofBlockCacheJob.hpp"
#include "FailBlockCacheJob.hpp"
#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestReleaseAheadJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadFileInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

std::uint64_t ResponseReadFileInJob::ReadRequestId()
{
    if (!_requestId) {
        GetReader() >> _requestId.emplace(NoWaitingRequest);
    }
    return *_requestId;
}

bool ResponseReadFileInJob::NeedsMainQueue()
{
    return ReadRequestId() != NoWaitingRequest;
}

ResponseInFuseNetworkJob::Message ResponseReadFileInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& /*fileTree*/)
{
    ZoneScopedN("ResponseReadFileInJob::ExecuteResponse");
    auto& reader = GetReader();
    const std::uint64_t requestId = ReadRequestId();
    int error = 0;
    fuse_ino_t inode = 0;
    size_t size = 0;
    off_t offset = 0;
    off_t skipped = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> inode;
    reader >> size;
    reader >> offset;
    reader >> skipped;
    reader >> remoteFile;
    reader >> error;

    TRACER() << "Execute"
             << " request=" << requestId
             << " inode=" << inode
             << " size=" << size
             << " offset=" << offset
             << " skipped=" << skipped
             << " remoteFile=" << remoteFile
             << " error=" << error;

    // Null for a block fetch: the reads that need it wait on the block.
    fuse_req_t request = nullptr;
    if (requestId != NoWaitingRequest) {
        request = TakeRequest(scheduler, requestId);
        if (request == nullptr) {
            return {};
        }
    }

    if (FileSystem::IsAheadFile(remoteFile)) {
        scheduler.Schedule(std::make_unique<RequestReleaseAheadJob>(remoteFile));
    }

    if (error != 0) {
        if (request != nullptr) {
            FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), error));
        } else {
            // A block fetch failed: its block is InFlight with reads waiting on it.
            dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleCacheTreeJob(std::make_unique<FailBlockCacheJob>(
                inode, offset + skipped, error, remoteFile));
        }
        return {};
    }

    Message data;
    reader >> data;

    if (data.empty()) {
        // The server read 0 bytes: offset + skipped is at or past its EOF.
        dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleCacheTreeJob(std::make_unique<EofBlockCacheJob>(
            request, inode, offset, skipped));
        return {};
    }

    // The leaf belongs to the cacheTreeQueue, and this thread is free for the next answer.
    dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleCacheTreeJob(std::make_unique<ApplyBlockCacheJob>(
        request, inode, size, offset, skipped, std::move(data)));

    return {};
}

} // namespace FastTransport::TaskQueue
