#include "ResponseReadFileJob.hpp"
#include <Tracy.hpp>

#include <cassert>
#include <cerrno>
#include <cstddef>
#include <memory>
#include <stop_token>
#include <sys/uio.h>

#include "IServerTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"

#define TRACER() LOGGER() << "[ResponseReadFileJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

void ResponseReadFileJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // See FuseNetworkJob::Accept for rationale on static_cast over dynamic_cast.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<ResponseReadFileJob> typedJob(static_cast<ResponseReadFileJob*>(job.release()));
    dynamic_cast<IServerTaskScheduler&>(scheduler).ScheduleResponseReadDiskJob(std::move(typedJob));
}

ResponseFuseNetworkJob::Message ResponseReadFileJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadFileJob::ExecuteResponse");
    fuse_req_t request = nullptr;
    fuse_ino_t inode = 0;
    size_t size = 0;
    off_t offset = 0;
    off_t skipped = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    auto& reader = GetReader();
    reader >> request;
    reader >> inode;
    reader >> size;
    reader >> offset;
    reader >> skipped;
    reader >> remoteFile;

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
        dataPackets = writer.GetDataPackets(1000);
    }
    if (dataPackets.empty()) {
        // ScheduleResponseReadDiskJob hands over enough packets for a block;
        // never dereference an empty list if that ever fails to hold.
        TRACER() << "no free packets for data";
        const int error = ENOBUFS;
        writer << error;
        return dataPackets;
    }
    assert(size <= dataPackets.size() * dataPackets.front()->GetPayload().size());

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
    Message readed = handleOwner->file2->Read(dataPackets, dataPackets.size() * dataPackets.front()->GetPayload().size(), offset + skipped);
    int error = 0;
    if (readed.empty()) {
        if (errno != 0) {
            error = errno;
            TRACER() << "preadv failed, error=" << error;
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
