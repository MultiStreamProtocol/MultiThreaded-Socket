#include "ResponseCopyRangeInJob.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/types.h>
#include <utility>

#include "FileCache/ResizeLeafCacheJob.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseCopyRangeInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseCopyRangeInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseCopyRangeInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t copyId = 0;
    int error = 0;
    reader >> copyId;
    reader >> error;

    std::uint64_t copied = 0;
    off_t size = 0;
    timespec mtime {};
    if (error == 0) {
        reader >> copied;
        reader >> size;
        reader >> mtime;
    }
    if (reader.IsBad()) {
        error = EIO;
    }
    TRACER() << "Execute"
             << " copy: " << copyId
             << " error: " << error
             << " copied: " << copied;

    auto copy = fileTree.GetClientSession().GetUnsyncedChanges().TakeCopy(copyId);
    if (!copy) {
        LOGGER() << "[ResponseCopyRangeInJob] " << "answer to an unknown copy: " << copyId;
        return GetFreeReadPackets();
    }

    Leaf& leaf = *copy->leaf;
    leaf.Client().NoteWriteAnswered(error == 0 ? &mtime : nullptr);
    if (error != 0 || copied == 0) {
        // The times are not those the client expected.
        leaf.Client().InvalidateAttributes();
    }
    // One that failed may have copied a part.
    const ResizeLeafCacheJob::Replaced replaced { .offset = copy->offset, .length = error != 0 ? copy->length : std::min<std::size_t>(copied, copy->length) };
    const auto newSize = leaf.Client().GetSizeAfter(copyId, error != 0 ? leaf.GetSize() : static_cast<std::uintmax_t>(size));
    leaf.Client().NoteSize(newSize);
    // The application must not read the old data after the reply.
    scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(copy->leaf, GetINode(leaf), newSize, replaced, nullptr,
        [reply = std::move(copy->reply), error, copied = replaced.length](fuse_req_t) mutable {
            reply(error, copied);
            return 0;
        }));

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
