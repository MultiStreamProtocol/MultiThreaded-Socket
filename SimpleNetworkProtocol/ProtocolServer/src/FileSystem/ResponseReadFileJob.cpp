#include "ResponseReadFileJob.hpp"
#include <Tracy.hpp>

#include <cassert>
#include <cerrno>
#include <cstddef>
#include <memory>
#include <stop_token>
#include <sys/uio.h>
#include <utility>

#include "HeaderTypes.hpp"
#include "IServerTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadFileJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

void ResponseReadFileJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // See FuseNetworkJob::Accept for rationale on static_cast over dynamic_cast.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<ResponseReadFileJob> typedJob(static_cast<ResponseReadFileJob*>(job.release()));
    dynamic_cast<IServerTaskScheduler&>(scheduler).ScheduleResponseReadDiskJob(std::move(typedJob));
}

void ResponseReadFileJob::ReadRequest()
{
    auto& reader = GetReader();
    reader >> _request;
    reader >> _inode;
    reader >> _size;
    reader >> _offset;
    reader >> _skipped;
    reader >> _remoteFile;
}

std::size_t ResponseReadFileJob::GetWriterPacketsNeeded() const
{
    return 1 + ((_size + Protocol::MaxPayloadSize - 1) / Protocol::MaxPayloadSize);
}

ResponseFuseNetworkJob::Message ResponseReadFileJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadFileJob::ExecuteResponse");
    const fuse_req* const request = _request;
    const fuse_ino_t inode = _inode;
    const std::size_t size = _size;
    const off_t offset = _offset;
    const off_t skipped = _skipped;
    const FileSystem::RemoteFileId remoteFile = _remoteFile;

    TRACER() << "Execute"
             << " request=" << request
             << " inode=" << inode
             << " size=" << size
             << " offset=" << offset
             << " skipped=" << skipped
             << " remoteFile=" << remoteFile;

    writer << MessageType::ResponseRead;
    writer << request;
    writer << inode;
    writer << size;
    writer << offset;
    writer << skipped;
    // Lets the client tell, on EBADF, which waiting reads used this handle.
    writer << remoteFile;

    Message dataPackets;
    {
        ZoneScopedN("ResponseReadFileJob::GetDataPackets");
        // Only what the client asked for (a cache block).
        dataPackets = writer.GetDataPackets((size + Protocol::MaxPayloadSize - 1) / Protocol::MaxPayloadSize);
    }
    if (dataPackets.empty() || size > dataPackets.size() * dataPackets.front()->GetPayload().size()) {
        // ScheduleResponseReadDiskJob hands over GetWriterPacketsNeeded, up to
        // its limit: a read larger than that is refused.
        TRACER() << "not enough packets for data";
        const int error = ENOBUFS;
        writer << error;
        return dataPackets;
    }

    // Pin the handle through the disk read: a concurrent ResponseReleaseJob
    // on the main queue may have already Take-n it from the registry, but its
    // shared_ptr keeps the underlying file alive until we drop `handleOwner`.
    auto handleOwner = fileTree.GetRemoteFileHandleRegistry().Acquire(remoteFile);
    if (handleOwner == nullptr) {
        TRACER() << "handle already released, replying EBADF";
        const int error = EBADF;
        writer << error;
        return dataPackets;
    }

    errno = 0;
    const std::size_t toRead = std::cmp_greater(size, skipped) ? size - static_cast<std::size_t>(skipped) : 0;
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
