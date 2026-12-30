#include "ResponseOpenJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <memory>
#include <stop_token>
#include <utility>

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
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t inode = 0;
    std::int32_t flags = 0;
    // Chosen by the client if it does not wait; then only a failure is answered.
    auto remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> requestId;
    reader >> inode;
    reader >> flags;
    reader >> remoteFile;
    const bool clientWaits = remoteFile == FileSystem::RemoteFileId::Invalid;

    TRACER() << "Execute"
             << " request: " << requestId;

    if (reader.IsBad()) {
        writer << MessageType::ResponseOpen;
        writer << requestId;
        writer << EIO;
        writer << inode;
        return {};
    }

    const Leaf& leaf = GetLeaf(inode, fileTree);

    // The kernel strips O_CREAT/O_EXCL and handles O_TRUNC with a setattr;
    // only the access mode matters here. Writes come at explicit offsets, so
    // O_APPEND is not used either (the kernel computes the append offset).
    auto file = std::make_unique<FileSystem::NativeFile>(leaf.GetFullPath());
    file->Open((flags & O_ACCMODE) | O_NOFOLLOW); // NOLINT(bugprone-signed-bitwise)
    const int error = file->IsOpened() ? 0 : errno;

    if (!clientWaits) {
        const auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file), error);
        if (!fileTree.GetServerFiles().GetRemoteFileHandleRegistry().RegisterAs(remoteFile, handle)) {
            LOGGER() << "[ResponseOpenJob] " << "the client sent a wrong ID for a file: " << remoteFile;
            return {};
        }
        // ResponseReleaseJob drops it, also when the open failed.
        leaf.AddRef();
        if (error == 0) {
            leaf.Server().NoteOpened(handle);
        } else {
            writer << MessageType::ResponseOpen;
            writer << requestId;
            writer << error;
            writer << inode;
        }
        return {};
    }

    writer << MessageType::ResponseOpen;
    writer << requestId;
    if (error != 0) {
        writer << error;
        return {};
    }

    leaf.AddRef();

    writer << error;
    // The registry owns the handle; a never-reused RemoteFileId goes on the
    // wire. See RemoteFileHandleRegistry.hpp for the hazards this avoids.
    auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file));
    leaf.Server().NoteOpened(handle);
    writer << fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Register(std::move(handle));

    return {};
}

} // namespace FastTransport::TaskQueue
