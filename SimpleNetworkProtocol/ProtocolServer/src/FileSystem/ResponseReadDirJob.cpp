#include "ResponseReadDirJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <stop_token>
#include <sys/stat.h>
#include <utility>

#include "DirectoryEntryWriter.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseReadDirJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadDirJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t inode = 0;
    size_t size = 0;
    off_t offset = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> requestId;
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

    if (reader.IsBad()) {
        // The answer to a readdir has no error, and an empty one would mean an empty
        // directory. The client fails any request with the error of this message.
        writer << MessageType::ResponseGetAttr;
        writer << requestId;
        writer << EIO;
        return {};
    }

    writer << MessageType::ResponseReadDir;
    writer << requestId;

    Protocol::DirectoryEntryWriter direcotoryWriter(writer.GetDataPackets(99));

    if (offset < 1) {
        direcotoryWriter.AddDirectoryEntry(".", inode, 0, 0);
    }

    if (offset < 2) {
        direcotoryWriter.AddDirectoryEntry("..", 1, 0, 1);
    }

    const auto& parent = GetLeaf(inode, fileTree);
    const auto& children = parent.GetChildren();

    auto child = children.begin();
    for (off_t i = 2; i <= offset && child != children.end(); ++i, ++child) {
    }

    for (off_t i = 0; std::cmp_less(i, size) && child != children.end(); ++i, ++child) {
        direcotoryWriter.AddDirectoryEntry(child->first, GetINode(*child->second), 0, i + 2);
    }

    writer << direcotoryWriter.GetWritedPackets();
    writer.AddFreePackets(direcotoryWriter.GetPackets());

    return {};
}

} // namespace FastTransport::TaskQueue
