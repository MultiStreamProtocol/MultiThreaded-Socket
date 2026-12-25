#include "ResponseGetAttrInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/stat.h>
#include <utility>

#include "FileCache/ResizeLeafCacheJob.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseGetAttrInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

void ResponseGetAttrInJob::TakeLocalAnswer(ITaskScheduler& scheduler, FileTree& fileTree, int error)
{
    const auto& change = GetChange();
    LocalChanges::End(fileTree, change);
    if (change.Empty()) {
        return;
    }
    Leaf& leaf = *change.leaf;
    if (change.truncates) {
        leaf.NoteTruncateAnswered();
    }
    if (error != 0) {
        // Nobody misses the attributes of a file that is gone.
        if (!leaf.IsDetached()) {
            LocalChanges::Refuse(fileTree, change, error);
            if (change.truncates) {
                // The next getattr brings the size.
                leaf.NoteForeignChange();
                UpdateData(scheduler, leaf, GetINode(leaf), leaf.GetLocalSize().value_or(leaf.GetSize()), DataChange::Foreign, nullptr, [](fuse_req_t) { return 0; });
            }
        }
        return;
    }
    struct stat attr {};
    ReadAttributes(attr);
    if (!leaf.HasWritesInFlight()) {
        leaf.SetServerMtime(attr.st_mtim);
    }
    if (!leaf.ChangedSince(change.changes)) {
        // The server's ctime, above all.
        attr.st_ino = GetINode(leaf);
        leaf.UpdateAttributes(attr);
    }
}

ResponseInFuseNetworkJob::Message ResponseGetAttrInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseGetAttrInJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    int error = 0;
    reader >> request;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << request;

    if (request == nullptr) {
        TakeLocalAnswer(scheduler, fileTree, error);
        return GetFreeReadPackets();
    }

    const auto sent = fileTree.TakeSentRequest(request);

    if (error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }

    struct stat stbuf {};
    reader >> stbuf.st_ino;
    reader >> stbuf.st_mode;
    reader >> stbuf.st_nlink;
    reader >> stbuf.st_size;
    reader >> stbuf.st_uid;
    reader >> stbuf.st_gid;
    reader >> stbuf.st_mtim;
    reader >> stbuf.st_atim;
    reader >> stbuf.st_ctim;

    // st_ino is the client inode; the kernel holds a reference to it.
    Leaf& leaf = GetLeaf(stbuf.st_ino, fileTree);
    // The file changed after the request was sent: the reply may be older.
    // It answers the request, but neither side keeps it.
    const bool stale = leaf.ChangedSince(sent.changes);
    const double timeout = stale ? 0.0 : 1.0;
    const bool isFile = S_ISREG(stbuf.st_mode); // NOLINT(bugprone-signed-bitwise)
    DataChange change = DataChange::None;
    if (stale) {
        leaf.ShowOwnChanges(stbuf);
    } else {
        if (sent.setsMtime) {
            leaf.SetServerMtime(stbuf.st_mtim);
        }
        change = CheckData(leaf, stbuf);
        leaf.UpdateAttributes(stbuf);
    }

    // The reply to the client's own truncate: the bytes it cut off or added
    // are zero, the client need not fetch them. The Leaf's size does not tell
    // whether there is anything to do: its shard may be behind.
    const auto size = static_cast<std::uintmax_t>(stbuf.st_size);
    const bool ownTruncate = isFile && sent.truncate == size;

    // Reply only after the cached data is put right, so the kernel cannot
    // read the old data after this reply.
    if (ownTruncate || change != DataChange::None) {
        auto reply = [stbuf, timeout](fuse_req_t req) { return fuse_reply_attr(req, &stbuf, timeout); };
        if (ownTruncate && !stale) {
            scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), stbuf.st_ino, size, ResizeLeafCacheJob::OwnTruncate {}, request, std::move(reply)));
        } else {
            UpdateData(scheduler, leaf, stbuf.st_ino, size, ownTruncate ? DataChange::Resized : change, request, std::move(reply));
        }
        return reader.GetPackets();
    }

    error = FUSE_ASSERT_REPLY(fuse_reply_attr(FUSE_UNTRACK(request), &stbuf, timeout));

    TRACER() << "Reply with attributes"
             << " request: " << request
             << " error: " << error;

    return reader.GetPackets();
}

} // namespace FastTransport::TaskQueue
