#include "ResizeLeafCacheJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <utility>

#include "FreeRecvPacketsJob.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() LOGGER() << "[ResizeLeafCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResizeLeafCacheJob::ResizeLeafCacheJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t clientInode, std::uintmax_t size, Written written, fuse_req_t request, Reply reply)
    : _leaf(std::move(leaf))
    , _clientInode(clientInode)
    , _size(size)
    , _written(written)
    , _request(request)
    , _reply(std::move(reply))
{
}

ResizeLeafCacheJob::~ResizeLeafCacheJob() // NOLINT(bugprone-exception-escape)
{
    // Destroyed without running (scheduler shut down): do not leave the
    // kernel waiting.
    if (_request != nullptr) {
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(_request), EIO));
    }
}

void ResizeLeafCacheJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& tree)
{
    ZoneScopedN("ResizeLeafCacheJob::ExecuteCachedTree");
    TRACER() << "inode: " << _clientInode << " size: " << _size;
    auto freePackets = _written.length > 0
        ? tree.FinishWrite(_clientInode, _written.offset, _written.length, _written.failed, _size)
        : tree.ResizeData(_clientInode, _size);
    if (!freePackets.empty()) {
        scheduler.ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
    }
    FUSE_ASSERT_REPLY(_reply(FUSE_UNTRACK(std::exchange(_request, nullptr))));
}

} // namespace FastTransport::TaskQueue
