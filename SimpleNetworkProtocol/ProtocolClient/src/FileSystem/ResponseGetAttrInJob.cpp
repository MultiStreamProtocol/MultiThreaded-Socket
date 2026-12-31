#include "ResponseGetAttrInJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <filesystem>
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
#include "MessageType.hpp"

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
        leaf.Client().NoteTruncateAnswered();
    }
    if (error != 0) {
        // Nobody misses the attributes of a file that is gone.
        if (!leaf.IsDetached()) {
            LocalChanges::Refuse(fileTree, change, error);
            if (change.truncates) {
                // The next getattr brings the size.
                leaf.Client().NoteForeignChange();
                UpdateData(scheduler, leaf, GetINode(leaf), leaf.Client().GetLocalSize().value_or(leaf.GetSize()), DataChange::Foreign, nullptr, [](fuse_req_t) { return 0; });
            }
        }
        return;
    }
    struct stat attr {};
    ReadAttributes(attr);
    if (!leaf.Client().HasWritesInFlight()) {
        leaf.Client().SetServerMtime(attr.st_mtim);
    }
    if (!leaf.Client().ChangedSince(change.changes)) {
        // The server's ctime, above all.
        attr.st_ino = GetINode(leaf);
        leaf.Client().UpdateAttributes(attr);
    }
}

ResponseInFuseNetworkJob::Message ResponseGetAttrInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseGetAttrInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    int error = 0;
    reader >> requestId;
    reader >> error;

    TRACER() << "Execute"
             << " request: " << requestId;

    if (requestId == NoWaitingRequest) {
        TakeLocalAnswer(scheduler, fileTree, error);
        return GetFreeReadPackets();
    }
    auto request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }

    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);

    if (error == ENOENT) {
        // A directory that someone else removed, or that a rename replaced, and
        // the kernel still holds. One that was moved the server still finds.
        const auto* const leaf = LocalChanges::ToLeaf(&fileTree, sent.inode);
        if (leaf != nullptr && leaf->IsDetached() && leaf->GetType() == std::filesystem::file_type::directory) {
            if (const auto reply = leaf->Client().GetRemovedStat(sent.inode); reply) {
                FUSE_ASSERT_REPLY(fuse_reply_attr(FUSE_UNTRACK(request), &reply.value(), 1.0));
                return {};
            }
        }
    }
    if (error != 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
        return {};
    }

    struct stat stbuf {};
    ReadAttributes(stbuf);
    if (sent.inode == 0 || reader.IsBad()) {
        // The server answers what it was not asked.
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EIO));
        return {};
    }

    // The kernel holds a reference to it.
    Leaf& leaf = GetLeaf(sent.inode, fileTree);
    stbuf.st_ino = sent.inode;
    // The file changed after the request was sent: the reply may be older.
    // It answers the request, but neither side keeps it.
    const bool stale = leaf.Client().ChangedSince(sent.changes);
    const double timeout = stale ? 0.0 : 1.0;
    const bool isFile = S_ISREG(stbuf.st_mode); // NOLINT(bugprone-signed-bitwise)
    DataChange change = DataChange::None;
    if (isFile && sent.truncate) {
        leaf.Client().NoteTruncated(*sent.truncate);
    }
    if (stale) {
        leaf.Client().ShowOwnChanges(stbuf);
        leaf.Client().NoteLastAttributes(stbuf);
    } else {
        if (sent.setsMtime) {
            leaf.Client().SetServerMtime(stbuf.st_mtim);
        }
        change = CheckData(leaf, stbuf);
        leaf.Client().UpdateAttributes(stbuf);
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
            scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(leaf.shared_from_this(), stbuf.st_ino, size, ResizeLeafCacheJob::OwnTruncate {}, std::move(request), std::move(reply)));
        } else {
            UpdateData(scheduler, leaf, stbuf.st_ino, size, ownTruncate ? DataChange::Resized : change, std::move(request), std::move(reply));
        }
        return reader.GetPackets();
    }

    error = FUSE_ASSERT_REPLY(fuse_reply_attr(FUSE_UNTRACK(request), &stbuf, timeout));

    TRACER() << "Reply with attributes"
             << " request: " << requestId
             << " error: " << error;

    return reader.GetPackets();
}

} // namespace FastTransport::TaskQueue
