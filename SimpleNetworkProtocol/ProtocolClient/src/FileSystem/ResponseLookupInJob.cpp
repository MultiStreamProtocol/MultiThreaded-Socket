#include "ResponseLookupInJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <sys/stat.h>

#include "ClientLeaf.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseLookupInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseLookupInJob::ResponseLookupInJob(NotFound notFound)
    : _notFound(notFound)
{
}

ResponseInFuseNetworkJob::Message ResponseLookupInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseLookupInJob::ExecuteResponse");
    TRACER() << "Execute";

    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    reader >> requestId;

    if (_notFound == NotFound::Error && TakeLocalAnswer(scheduler, fileTree, requestId)) {
        return {};
    }
    auto request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }

    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);
    // Also the reply to mkdir and mknod (see MessageType::ResponseMknod).
    fuse_entry_param entry {};
    if (const int error = ReadEntry(fileTree, sent, entry); error != 0) {
        if (error == ENOENT && _notFound == NotFound::CacheNegative) {
            NoteMissing(fileTree);
            // inode 0 with a timeout: the kernel caches that the name is missing.
            fuse_entry_param negative {};
            negative.entry_timeout = fileTree.GetKernelTimeout();
            FUSE_ASSERT_REPLY(fuse_reply_entry(FUSE_UNTRACK(request), &negative));
            return {};
        }
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }
    // mkdir: the client knows every entry of the empty directory it made.
    if (_notFound == NotFound::Error && S_ISDIR(entry.attr.st_mode)) { // NOLINT(bugprone-signed-bitwise)
        if (auto* leaf = ToClientLeaf(entry.ino); leaf != nullptr) {
            leaf->Directory().SetChildrenKnown(true);
        }
    }
    ReplyEntry(scheduler, std::move(request), entry, [entry](fuse_req_t req) { return fuse_reply_entry(req, &entry); });

    return {};
}

} // namespace FastTransport::TaskQueue
