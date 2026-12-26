#include "ResponseReadDirPlusJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <sys/stat.h>

#include "DirectoryEntryWriter.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"
#include "ServerXattr.hpp"
#include "Xattr.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadDirPlusJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseReadDirPlusJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadDirPlusJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    fuse_ino_t clientInode = 0;
    fuse_ino_t inode = 0;
    size_t size = 0;
    off_t offset = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> requestId;
    reader >> clientInode;
    reader >> inode;
    reader >> size;
    reader >> offset;
    reader >> remoteFile;

    TRACER() << "Execute"
             << " request: " << requestId
             << " inode: " << inode
             << " size: " << size
             << " offset: " << offset
             << " file: " << remoteFile;

    writer << MessageType::ResponseReadDirPlus;
    writer << requestId;
    writer << clientInode;

    Protocol::DirectoryEntryWriter direcotoryWriter(writer.GetDataPackets(99));

    auto& parent = GetLeaf(inode, fileTree);
    // Not the listed directories: the kernel keeps their entries for a second
    // only, and asks again when they are used.
    fileTree.GetServerFiles().WatchDirectory(parent);
    size_t writedSize = 0;
    if (offset < 1) {
        struct stat stbuf {};
        memset(&stbuf, 0, sizeof(stbuf));
        stat(parent.GetFullPath().c_str(), &stbuf);
        stbuf.st_ino = inode;
        writedSize += direcotoryWriter.AddDirectoryEntryPlus(".", &stbuf, 1, 0);
    }

    if (offset < 2) {
        struct stat stbuf {};
        memset(&stbuf, 0, sizeof(stbuf));
        stbuf.st_ino = 1;
        writedSize += direcotoryWriter.AddDirectoryEntryPlus("..", &stbuf, 2, 0);
    }

    parent.Rescan();
    const auto& children = parent.GetChildren();
    const auto directory = parent.GetFullPath();

    auto child = children.begin();
    off_t inodeIndex = 3;
    for (; inodeIndex <= offset && child != children.end(); ++inodeIndex, ++child) {
    }

    for (; child != children.end() && writedSize + direcotoryWriter.GetEntryPlusSize(child->first) < size; ++inodeIndex, ++child) {
        if (child->second->IsDeleted()) {
            continue;
        }

        const std::string name = child->first;
        struct stat stbuf {};
        const auto path = directory / name;
        if (lstat(path.c_str(), &stbuf) != 0 && errno == ENOENT) {
            // Deleted while nobody watched. It keeps its place in the tree, so
            // the offsets of the listing do not shift; a lookup drops it.
            continue;
        }
        fileTree.GetServerFiles().BindEntry(parent, name, stbuf, FileTypeFromMode(stbuf.st_mode), false);
        // It may have replaced the entry: another name of a file the tree has.
        child = children.find(name);
        stbuf.st_ino = GetINode(*child->second);
        writedSize += direcotoryWriter.AddDirectoryEntryPlus(child->first, &stbuf, inodeIndex, HasNoXattrs(path) ? NoXattrsFlag : 0);
        child->second->AddRef();
    }

    writer << direcotoryWriter.GetWritedPackets();
    writer.AddFreePackets(direcotoryWriter.GetPackets());

    return {};
}

} // namespace FastTransport::TaskQueue
