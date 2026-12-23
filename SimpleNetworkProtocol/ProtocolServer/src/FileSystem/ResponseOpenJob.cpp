#include "ResponseOpenJob.hpp"
#include <Tracy.hpp>

#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseOpenJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseOpenJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseOpenJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t inode = 0;
    fuse_file_info fileInfo {};
    reader >> request;
    reader >> inode;
    reader >> fileInfo;

    TRACER() << "Execute"
             << " request: " << request;

    const Leaf& leaf = GetLeaf(inode, fileTree);

    writer << MessageType::ResponseOpen;
    writer << request;

    // The kernel strips O_CREAT/O_EXCL and handles O_TRUNC with a setattr;
    // only the access mode matters here. Writes come at explicit offsets, so
    // O_APPEND is not used either (the kernel computes the append offset).
    auto file = std::make_unique<FileSystem::NativeFile>(leaf.GetFullPath());
    file->Open(fileInfo.flags & O_ACCMODE); // NOLINT(hicpp-signed-bitwise)
    if (!file->IsOpened()) {
        writer << errno;
        return {};
    }

    leaf.AddRef();

    writer << 0; // No error
    writer << fileInfo;
    // The registry owns the handle; a never-reused RemoteFileId goes on the
    // wire. See RemoteFileHandleRegistry.hpp for the hazards this avoids.
    auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file));
    leaf.NoteOpened(handle);
    const auto remoteFile = fileTree.GetRemoteFileHandleRegistry().Register(std::move(handle));
    writer << remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
