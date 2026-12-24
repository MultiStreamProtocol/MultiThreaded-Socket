#include "ResponseGetAttrJob.hpp"
#include <Tracy.hpp>
#include <cerrno>

#include <fuse3/fuse_lowlevel.h>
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
    fuse_req_t request = nullptr;
    fuse_ino_t clientInode = 0;
    fuse_ino_t inode = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> request;
    reader >> clientInode;
    reader >> inode;
    reader >> remoteFile;

    writer << MessageType::ResponseGetAttr;
    writer << request;

    int error = 0;
    struct stat stbuf {};

    if (inode == FUSE_ROOT_ID) {
        writer << error;
        writer << clientInode;
        // The exact types the client reads: an int here would shift every
        // field after it.
        writer << static_cast<mode_t>(S_IFDIR | 0755); // NOLINT(hicpp-signed-bitwise)
        writer << static_cast<nlink_t>(2);
        writer << stbuf.st_size;
        writer << stbuf.st_uid;
        writer << stbuf.st_gid;
        writer << stbuf.st_mtim;
        writer << stbuf.st_atim;
        writer << stbuf.st_ctim;
        return {};
    }

    auto handleOwner = remoteFile != FileSystem::RemoteFileId::Invalid
        ? fileTree.GetRemoteFileHandleRegistry().Acquire(remoteFile)
        : nullptr;
    // Before the attributes are read: the client keeps them.
    fileTree.WatchDirectory(GetLeaf(inode, fileTree));
    // A file that could not be opened still has attributes.
    if (handleOwner != nullptr && handleOwner->openError == 0) {
        error = handleOwner->file2->Stat(stbuf) == 0 ? 0 : errno;
    } else {
        error = stat(GetFilePath(GetLeaf(inode, fileTree)).c_str(), &stbuf) == 0 ? 0 : errno;
    }

    writer << error;

    if (error == 0) {
        writer << clientInode;
        writer << stbuf.st_mode;
        writer << stbuf.st_nlink;
        writer << stbuf.st_size;
        writer << stbuf.st_uid;
        writer << stbuf.st_gid;
        writer << stbuf.st_mtim;
        writer << stbuf.st_atim;
        writer << stbuf.st_ctim;
    }

    return {};
}

} // namespace FastTransport::TaskQueue
