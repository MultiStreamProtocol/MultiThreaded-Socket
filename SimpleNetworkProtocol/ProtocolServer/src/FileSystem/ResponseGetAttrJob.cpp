#include "ResponseGetAttrJob.hpp"
#include <Tracy.hpp>
#include <cerrno>

#include <cstdint>
#include <stop_token>
#include <sys/stat.h>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseGetAttrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseGetAttrJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseGetAttrJob::ExecuteResponse");
    TRACER() << "Execute";

    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t clientInode = 0;
    std::uint64_t inode = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> requestId;
    reader >> clientInode;
    reader >> inode;
    reader >> remoteFile;

    writer << MessageType::ResponseGetAttr;
    writer << requestId;
    if (reader.IsBad()) {
        writer << EIO;
        return {};
    }

    int error = 0;
    struct stat stbuf {};

    const auto handleOwner = remoteFile != FileSystem::RemoteFileId::Invalid
        ? fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(remoteFile)
        : nullptr;
    // Before the attributes are read: the client keeps them.
    fileTree.GetServerFiles().WatchDirectory(GetLeaf(inode, fileTree));
    // A file that could not be opened still has attributes.
    if (handleOwner != nullptr && handleOwner->openError == 0) {
        error = handleOwner->file2->Stat(stbuf) == 0 ? 0 : errno;
    } else {
        error = Stat(GetLeaf(inode, fileTree), stbuf) == 0 ? 0 : errno;
    }

    writer << error;

    if (error == 0) {
        writer << clientInode;
        writer << stbuf.st_mode;
        writer << static_cast<std::uint64_t>(stbuf.st_nlink); // as WriteAttributes
        writer << stbuf.st_size;
        writer << stbuf.st_uid;
        writer << stbuf.st_gid;
        writer << stbuf.st_mtim;
        writer << stbuf.st_atim;
        writer << stbuf.st_ctim;
        writer << stbuf.st_rdev;
    }

    return {};
}

} // namespace FastTransport::TaskQueue
