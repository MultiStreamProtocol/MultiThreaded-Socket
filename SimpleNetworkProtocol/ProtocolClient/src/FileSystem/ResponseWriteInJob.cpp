#include "ResponseWriteInJob.hpp"
#include <Tracy.hpp>
#include <cerrno>

#include <algorithm>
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
#include "RemoteFileSystem.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseWriteInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseWriteInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseWriteInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t writeId = 0;
    int error = 0;
    reader >> writeId;
    reader >> error;

    TRACER() << "Execute"
             << " write: " << writeId
             << " error: " << error;

    off_t size = 0;
    timespec mtime {};
    if (error == 0) {
        reader >> size;
        reader >> mtime;
    }
    if (reader.IsBad()) {
        error = EIO;
    }

    auto& unsynced = fileTree.GetClientSession().GetUnsyncedChanges();
    auto write = unsynced.TakeWrite(writeId);
    if (!write) {
        LOGGER() << "[ResponseWriteInJob] " << "answer to an unknown write: " << writeId;
        return GetFreeReadPackets();
    }

    Leaf& leaf = *write->leaf;
    if ((error == ENOENT || error == EBADF) && leaf.IsDetached()) {
        // The server was started anew, and could not open the file again: it was
        // unlinked. There is nobody to miss the data.
        error = 0;
        size = static_cast<off_t>(leaf.Client().GetSize());
        mtime = {};
    }
    leaf.Client().NoteWriteAnswered(error == 0 ? &mtime : nullptr);
    if (error != 0) {
        leaf.Client().InvalidateAttributes();
        // The kernel has the refused bytes.
        leaf.Client().NoteForeignChange();
        if (!write->reply) {
            // The application was told it succeeded.
            LOGGER() << "[ResponseWriteInJob] " << "a confirmed write failed on the server"
                     << " file: " << leaf.GetName()
                     << " offset: " << write->offset
                     << " size: " << write->length
                     << " error: " << error;
            leaf.Client().NoteWriteFailed(error);
        }
    }

    // The cache shard ends the write (BlockCache::FinishWrite): on failure the bytes
    // it put into the cache are dropped. Later writes and truncates may have
    // changed the size the server knew.
    const ResizeLeafCacheJob::Written finished { .offset = write->offset, .length = write->length, .failed = error != 0, .notifier = RemoteFileSystem::notifier.load() };
    const auto newSize = leaf.Client().GetSizeAfter(writeId, static_cast<std::uintmax_t>(size));
    if (error == 0) {
        leaf.Client().NoteSize(newSize);
    } else if (!leaf.Client().GetLocalSize()) {
        leaf.Client().ForgetSize();
    }
    scheduler.Schedule(std::make_unique<ResizeLeafCacheJob>(write->leaf, GetINode(leaf), newSize, finished, nullptr,
        [reply = std::move(write->reply), error](fuse_req_t) mutable {
            if (reply) {
                reply(error);
            }
            return 0;
        }));

    while (auto confirmed = unsynced.TakeConfirmed()) {
        confirmed->reply(0);
    }

    return GetFreeReadPackets();
}

} // namespace FastTransport::TaskQueue
