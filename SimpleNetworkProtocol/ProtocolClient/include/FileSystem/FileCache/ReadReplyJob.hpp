#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>

#include "FileCache/PinnedFuseBufVec.hpp"
#include "Job.hpp"

namespace FastTransport::FileCache {

// Answers a read with data that is in memory, on a thread for replies: the kernel sends
// the reads of one file several at a time, and the file's shard alone would copy them one
// after another.
class ReadReplyJob final : public TaskQueue::Job {
public:
    // A smaller read is answered sooner than it is handed over.
    static constexpr std::size_t MinSize = 64UL * 1024;

    ReadReplyJob(fuse_req_t request, FileSystem::FileCache::PinnedFuseBufVec data);
    ReadReplyJob(const ReadReplyJob&) = delete;
    ReadReplyJob(ReadReplyJob&&) = delete;
    ReadReplyJob& operator=(const ReadReplyJob&) = delete;
    ReadReplyJob& operator=(ReadReplyJob&&) = delete;
    // Replies with EIO if Reply was not called.
    ~ReadReplyJob() override;

    void Accept(TaskQueue::ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;
    void Reply();

private:
    fuse_req_t _request;
    FileSystem::FileCache::PinnedFuseBufVec _data;
};

} // namespace FastTransport::FileCache
