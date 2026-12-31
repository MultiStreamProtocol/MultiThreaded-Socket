#include "RequestFlushJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <utility>

#include "ClientLeaf.hpp"
#include "FuseNetworkJob.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestFlushJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestFlushJob::RequestFlushJob(FileSystem::WaitingRequest request, fuse_ino_t inode, FileHandle* handle)
    : _request(std::move(request))
    , _inode(inode)
    , _handle(handle)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestFlushJob::ExecuteMain(std::stop_token /*stop*/, Writer& /*writer*/)
{
    ZoneScopedN("RequestFlushJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request;
    NoteUsed(_inode);

    const auto* leaf = ToClientLeaf(_inode);
    const int error = leaf != nullptr ? leaf->Client().TakeWriteError(_handle->failedWritesSeen) : 0;
    FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(_request), error));
    return {};
}

} // namespace FastTransport::TaskQueue
