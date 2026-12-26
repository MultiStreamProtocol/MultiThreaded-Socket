#include "ResponseOpenDirJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <utility>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseOpenDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseOpenDirJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseOpenDirJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    fuse_ino_t inode = 0;
    fuse_file_info fileInfo {};
    reader >> requestId;
    reader >> inode;
    reader >> fileInfo;

    TRACER() << "Execute"
             << " request: " << requestId;

    Leaf& leaf = GetLeaf(inode, fileTree);
    leaf.AddRef();

    writer << MessageType::ResponseOpenDir;
    writer << requestId;

    auto file = std::make_unique<FileSystem::NativeFile>(leaf.GetFullPath());
    file->Open();
    if (!file->IsOpened()) {
        writer << errno;
        // No releasedir comes for it.
        fileTree.GetServerFiles().ReleaseReferences(leaf, 1);
        return {};
    }

    leaf.NoteListing(1);
    writer << 0; // No error
    writer << fileInfo;
    const auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file));
    leaf.NoteOpened(handle);
    writer << fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Register(handle);

    return {};
}

} // namespace FastTransport::TaskQueue
