#include "RequestWriteJob.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>
#include <limits>
#include <memory>
#include <span>
#include <sys/stat.h>
#include <utility>

#include "ApplyWriteToCacheJob.hpp"
#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseNotifier.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileSystem.hpp"
#include "SendPool.hpp"
#include "UnsyncedChanges.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestWriteJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestWriteJob::RequestWriteJob(ITaskScheduler& scheduler, FileSystem::WaitingRequest request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t offset, Data data)
    : _scheduler(scheduler)
    , _request(std::move(request))
    , _inode(inode)
    , _remoteFile(remoteFile)
    , _offset(offset)
    , _data(std::move(data))
{
    TRACER() << "Create";
}

void RequestWriteJob::LayOut(Message& packets, std::size_t size)
{
    auto& first = *packets.front();
    first.SetPayloadSize(IsApart(size, first.GetCapacity()) ? DataOffset : first.GetCapacity());
}

RequestWriteJob::Data RequestWriteJob::Prepare(Protocol::SendPool& pool, Message&& packets, std::size_t size)
{
    // There may be less to read than LayOut was told.
    auto& first = *packets.front();
    const bool isApart = first.GetPayload().size() == DataOffset;
    const std::size_t count = isApart ? 1 + Protocol::CountPackets(size, first.GetCapacity()) : Protocol::CountPackets(DataOffset + size, first.GetCapacity());
    Data data { .packets = packets.TryGenerate(count), .shared = nullptr, .isApart = isApart };
    pool.GiveBack(std::move(packets));
    data.shared = pool.Share(data.packets, DataOffset, size);
    return data;
}

void RequestWriteJob::Repeat(Writer& writer, std::span<const std::byte> head, const ChangeJournal::FileData& data)
{
    // The number of bytes is the last field before them.
    std::uint64_t size = data.size;
    writer.write(head.data(), head.size() - sizeof(size));
    const auto sizePlace = writer.Reserve(sizeof(size));
    FileSystem::NativeFile file(data.file);
    file.Open(O_RDONLY);
    if (const int error = file.IsOpened() ? file.Read(writer.Reserve(data.size), data.offset) : errno; error != 0) {
        LOGGER() << "[RequestWriteJob] " << "a confirmed write cannot be read back from " << data.file << " offset: " << data.offset << " size: " << data.size << " error: " << error;
        // More than any message has: the server refuses it.
        size = std::numeric_limits<std::uint64_t>::max();
    }
    auto bytes = std::as_bytes(std::span(&size, 1));
    for (const auto part : sizePlace) {
        std::ranges::copy(bytes.first(part.size()), part.begin());
        bytes = bytes.subspan(part.size());
    }
}

FuseNetworkJob::Message RequestWriteJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestWriteJob::ExecuteMain");
    const std::size_t size = _data.shared->GetData().Size();
    TRACER() << "Execute"
             << " request: " << _request
             << " offset: " << _offset
             << " size: " << size;

    // The kernel holds the inode for the whole request, so its Leaf is alive.
    auto& leaf = *ToClientLeaf(_inode);
    const timespec now = LocalChanges::Now();
    // Such a write drops the set-user-ID bits. The kernel leaves that to the file
    // system if the write is direct (SetDirectWrites), and still knows the old mode.
    const bool byUser = fuse_req_ctx(_request.Get())->uid != 0;
    const auto& attributes = leaf.Client().GetAttributes();
    const bool kernelHasOldMode = byUser && (!attributes || (attributes->mode & (S_ISUID | S_ISGID)) != 0); // NOLINT(bugprone-signed-bitwise)
    leaf.Client().NoteWriteSent(static_cast<std::uintmax_t>(_offset) + size, now);
    FileSystem::UnsyncedChanges::Reply reply = [request = std::move(_request), length = size](int error) mutable {
        FUSE_ASSERT_REPLY(error != 0 ? fuse_reply_err(FUSE_UNTRACK(request), error) : fuse_reply_write(FUSE_UNTRACK(request), length));
    };
    _writeId = GetTree()->GetClientSession().GetUnsyncedChanges().AddWrite(leaf.shared_from_this(), _offset, size, reply);
    leaf.Client().NoteNewestWrite(_writeId);

    KeepFileOrder(leaf);
    GetChange().written = leaf.shared_from_this();
    writer << MessageType::RequestWrite;
    writer << _writeId;
    writer << _remoteFile;
    writer << _offset;
    writer << now;
    writer << static_cast<std::uint8_t>(byUser ? 1 : 0);
    writer << static_cast<std::uint64_t>(size);
    if (_data.isApart) {
        writer.EndPacket();
    }
    writer.Accept(DataOffset, size);

    // Without a name on the server nobody could find the data after a crash.
    if (!leaf.IsDetached()) {
        GetContext().Need(leaf);
        GetContext().file = _remoteFile;
        GetContext().fileInode = leaf.GetServerInode();
    }
    SetLoggedData(_data.shared);
    LogRequest(writer);

    // From here, not from the FUSE thread: a block that a read asks for after
    // the shard ran this job is requested after the write was sent, so the
    // server reads it with the new bytes.
    _scheduler.get().Schedule(std::make_unique<ApplyWriteToCacheJob>(leaf.shared_from_this(), _inode, _offset, std::move(_data.shared), GetPlacer()));
    // Not before: a read that follows the reply runs on the shard after that job,
    // so it finds the bytes.
    if (reply) {
        reply(0);
    }
    if (auto* const notifier = RemoteFileSystem::notifier.load(); kernelHasOldMode && notifier != nullptr) {
        notifier->InvalidateAttributes(_inode);
    }

    return {};
}

void RequestWriteJob::OnFailed()
{
    // The server will not answer it. What is left of it replies to the application.
    (void)GetTree()->GetClientSession().GetUnsyncedChanges().TakeWrite(_writeId);
}

} // namespace FastTransport::TaskQueue
