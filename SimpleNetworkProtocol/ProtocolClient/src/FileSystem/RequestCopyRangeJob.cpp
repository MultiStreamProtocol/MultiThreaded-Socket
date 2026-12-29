#include "RequestCopyRangeJob.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "UnsyncedChanges.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestCopyRangeJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestCopyRangeJob::RequestCopyRangeJob(fuse_req_t request, const Place& from, const Place& destination, std::size_t length)
    : _request(request)
    , _from(from)
    , _to(destination)
    , _length(std::min(length, MaxLength))
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestCopyRangeJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestCopyRangeJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " from: " << _from.offset
             << " to: " << _to.offset
             << " length: " << _length;
    NoteUsed(_from.inode);
    NoteUsed(_to.inode);

    // The kernel holds both inodes for the whole request.
    auto& source = *ToClientLeaf(_from.inode);
    auto& target = *ToClientLeaf(_to.inode);
    const timespec now = LocalChanges::Now();
    // As far as the client knows; the answer tells.
    const std::uintmax_t sourceSize = source.Client().GetSize();
    const auto begin = static_cast<std::uintmax_t>(_from.offset);
    const std::uintmax_t expected = std::min<std::uintmax_t>(_length, sourceSize > begin ? sourceSize - begin : 0);
    target.Client().NoteWriteSent(expected == 0 ? 0 : static_cast<std::uintmax_t>(_to.offset) + expected, now);

    const auto copyId = GetTree()->GetClientSession().GetUnsyncedChanges().AddCopy({
        .leaf = target.shared_from_this(),
        .offset = _to.offset,
        .length = _length,
        .reply = [request = _request](int error, std::size_t copied) {
            if (error != 0) {
                FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
            } else {
                FUSE_ASSERT_REPLY(fuse_reply_write(FUSE_UNTRACK(request), copied));
            }
        },
    });
    target.Client().NoteNewestWrite(copyId);

    // Not KeepFileOrder: an fsync of one file must not take its changes past a
    // copy that needs those of the other.
    KeepOrder(&source);
    KeepOrder(&target);
    GetChange().written = target.shared_from_this();
    writer << MessageType::RequestCopyRange;
    writer << copyId;
    writer << _from.file;
    writer << _from.offset;
    writer << _to.file;
    writer << _to.offset;
    writer << static_cast<std::uint64_t>(_length);
    writer << now;

    return {};
}

} // namespace FastTransport::TaskQueue
