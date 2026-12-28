#include "ResponseReadFileJob.hpp"
#include <Tracy.hpp>

#include <cassert>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stop_token>
#include <sys/uio.h>
#include <utility>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "PayloadSize.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadFileJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

void ResponseReadFileJob::ReadRequest()
{
    auto& reader = GetReader();
    reader >> _requestId;
    reader >> _inode;
    reader >> _size;
    reader >> _offset;
    reader >> _skipped;
    reader >> _remoteFile;
}

std::size_t ResponseReadFileJob::GetWriterPacketsNeeded(std::size_t payloadSize) const
{
    return 1 + Protocol::CountPackets(GetReadSize(), payloadSize);
}

std::size_t ResponseReadFileJob::GetReadSize() const
{
    return std::cmp_greater(_size, _skipped) ? _size - static_cast<std::size_t>(_skipped) : 0;
}

ResponseFuseNetworkJob::Message ResponseReadFileJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadFileJob::ExecuteResponse");
    const std::uint64_t requestId = _requestId;
    const std::uint64_t inode = _inode;
    const std::size_t size = _size;
    const off_t offset = _offset;
    const off_t skipped = _skipped;
    const FileSystem::RemoteFileId remoteFile = _remoteFile;

    TRACER() << "Execute"
             << " request=" << requestId
             << " inode=" << inode
             << " size=" << size
             << " offset=" << offset
             << " skipped=" << skipped
             << " remoteFile=" << remoteFile;

    writer << MessageType::ResponseRead;
    writer << requestId;
    writer << inode;
    writer << size;
    writer << offset;
    writer << skipped;
    // Lets the client tell, on EBADF, which waiting reads used this handle.
    writer << remoteFile;
    if (GetReader().IsBad()) {
        writer << EIO;
        return {};
    }

    const std::size_t toRead = GetReadSize();
    const std::size_t payloadSize = writer.GetPayloadSize();
    Message dataPackets;
    {
        ZoneScopedN("ResponseReadFileJob::GetDataPackets");
        // Only what the client asked for: a cache block or a part of one.
        dataPackets = writer.GetDataPackets(Protocol::CountPackets(toRead, payloadSize));
    }
    if (toRead > dataPackets.size() * payloadSize) {
        // ScheduleResponseDiskJob hands over GetWriterPacketsNeeded, up to
        // its limit: a read larger than that is refused.
        TRACER() << "not enough packets for data";
        const int error = ENOBUFS;
        writer << error;
        return dataPackets;
    }

    // Pin the handle through the disk read: a concurrent ResponseReleaseJob
    // on the main queue may have already Take-n it from the registry, but its
    // shared_ptr keeps the underlying file alive until we drop `handleOwner`.
    const auto handleOwner = fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(remoteFile);
    if (handleOwner == nullptr) {
        TRACER() << "handle already released, replying EBADF";
        const int error = EBADF;
        writer << error;
        return dataPackets;
    }

    if (handleOwner->openError != 0) {
        writer << handleOwner->openError;
        return dataPackets;
    }

    errno = 0;
    Message readed = toRead == 0 ? Message() : handleOwner->file2->Read(dataPackets, toRead, offset + skipped);
    int error = 0;
    if (readed.empty()) {
        if (errno != 0) {
            error = errno;
            LOGGER() << "[ResponseReadFileJob] " << "preadv failed, error=" << error;
            writer << error;
            return dataPackets;
        }
        // preadv returned 0: offset is at/after EOF, i.e. the file shrank since
        // the client learned its size. That is a successful read of 0 bytes.
        TRACER() << "offset at or past EOF";
    }

    writer << error;
    {
        ZoneScopedN("ResponseReadFileJob::WriteReaded");
        writer << std::move(readed);
    }

    return dataPackets;
}

} // namespace FastTransport::TaskQueue
