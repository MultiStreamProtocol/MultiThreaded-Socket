#include "FileCache/ReadReplyJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <span>
#include <utility>

#include "FileCache/FuseReplyBufVec.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Job.hpp"
#include "Logger.hpp"

namespace FastTransport::FileCache {

ReadReplyJob::ReadReplyJob(fuse_req_t request, FileSystem::FileCache::PinnedFuseBufVec data)
    : _request(request)
    , _data(std::move(data))
{
}

ReadReplyJob::~ReadReplyJob() // NOLINT(bugprone-exception-escape)
{
    if (_request != nullptr) {
        LOGGER() << "[ReadReplyJob] " << "destroyed without a reply, replying EIO";
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(_request), EIO));
    }
}

void ReadReplyJob::Accept(TaskQueue::ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast): Accept is called on the job itself
    std::unique_ptr<ReadReplyJob> reply(static_cast<ReadReplyJob*>(job.release()));
    dynamic_cast<TaskQueue::IClientTaskScheduler&>(scheduler).ScheduleReadReply(std::move(reply));
}

void ReadReplyJob::Reply()
{
    ZoneScopedN("ReadReplyJob::Reply");
    std::span<const std::byte> bytes;
    {
        const auto data = std::move(_data);
        const auto pieces = FileSystem::FileCache::BuildReplyIov(data.get());
        if (!pieces) {
            FUSE_REPLY_SHUTDOWN(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(std::exchange(_request, nullptr)), data.get()));
            return;
        }
        bytes = FileSystem::FileCache::GatherPieces(*pieces);
        // The packets are free before the reply: after it the application may close and
        // delete the file, and they would not find the way back to their pool.
    }
    FUSE_REPLY_SHUTDOWN(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), reinterpret_cast<const char*>(bytes.data()), bytes.size())); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

} // namespace FastTransport::FileCache
