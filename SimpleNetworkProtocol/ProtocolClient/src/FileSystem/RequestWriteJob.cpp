#include "RequestWriteJob.hpp"
#include <Tracy.hpp>

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <span>
#include <utility>

#include "ApplyWriteToCacheJob.hpp"
#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "HeaderTypes.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "UnsyncedChanges.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestWriteJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestWriteJob::RequestWriteJob(ITaskScheduler& scheduler, fuse_req_t request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t offset, std::shared_ptr<const std::vector<std::byte>> data)
    : _scheduler(scheduler)
    , _request(request)
    , _inode(inode)
    , _remoteFile(remoteFile)
    , _offset(offset)
    , _data(std::move(data))
{
    TRACER() << "Create";
}

std::size_t RequestWriteJob::GetWriterPacketsNeeded() const
{
    // The data plus a few packets for the header fields.
    static constexpr std::size_t HeaderPackets = 2;
    return (_data->size() / Protocol::MaxPayloadSize) + HeaderPackets;
}

FuseNetworkJob::Message RequestWriteJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestWriteJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " offset: " << _offset
             << " size: " << _data->size();

    // The kernel holds the inode for the whole request, so its Leaf is alive.
    auto& leaf = *ToClientLeaf(_inode);
    const timespec now = LocalChanges::Now();
    leaf.NoteWriteSent(static_cast<std::uintmax_t>(_offset) + _data->size(), now);
    FileSystem::UnsyncedChanges::Reply reply = [gate = GetGate(), request = _request, length = _data->size()](int error) {
        if (error != 0) {
            FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), error));
            return;
        }
        gate([request, length] { FUSE_ASSERT_REPLY(fuse_reply_write(FUSE_UNTRACK(request), length)); });
    };
    const auto writeId = GetTree()->GetUnsyncedChanges().AddWrite(leaf.shared_from_this(), _offset, _data->size(), reply);

    KeepFileOrder(leaf);
    writer << MessageType::RequestWrite;
    writer << writeId;
    writer << _remoteFile;
    writer << _offset;
    writer << now;
    writer << std::span<const std::byte>(*_data);

    // Without a name on the server nobody could find the data after a crash.
    if (!leaf.IsDetached()) {
        GetContext().Need(leaf);
        GetContext().file = _remoteFile;
        GetContext().fileInode = leaf.GetServerInode();
    }
    SetLoggedData(_data);
    LogRequest(writer);

    // From here, not from the FUSE thread: a block that a read asks for after
    // the shard ran this job is requested after the write was sent, so the
    // server reads it with the new bytes.
    _scheduler.get().Schedule(std::make_unique<ApplyWriteToCacheJob>(leaf.shared_from_this(), _inode, _offset, std::move(_data), std::move(reply)));

    return {};
}

} // namespace FastTransport::TaskQueue
