#include "ResponseOpenDirJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <memory>
#include <stop_token>
#include <utility>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseOpenDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

void ResponseOpenDirJob::OpenAs(FileSystem::RemoteFileId remoteFile, const Leaf& leaf, FileTree& fileTree)
{
    auto file = std::make_unique<FileSystem::NativeFile>(leaf.GetFullPath());
    file->Open();
    const int error = file->IsOpened() ? 0 : errno;
    const auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file), error);
    if (!fileTree.GetServerFiles().GetRemoteFileHandleRegistry().RegisterAs(remoteFile, handle)) {
        LOGGER() << "[ResponseOpenDirJob] " << "the client sent a wrong ID for a directory: " << remoteFile;
        return;
    }
    // ResponseReleaseDirJob drops them, also when the open failed.
    leaf.AddRef();
    leaf.Server().NoteListing(1);
    if (error == 0) {
        leaf.Server().NoteOpened(handle);
    } else {
        // The client has listed it from what it knew. An fsync gets the error.
        LOGGER() << "[ResponseOpenDirJob] " << "cannot open a directory the application was told is open: " << leaf.GetFullPath() << " error: " << error;
    }
}

ResponseFuseNetworkJob::Message ResponseOpenDirJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseOpenDirJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t inode = 0;
    reader >> requestId;
    reader >> inode;
    // As in ResponseOpenJob: chosen by the client if it does not wait.
    auto remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> remoteFile;

    TRACER() << "Execute"
             << " request: " << requestId;

    if (!reader.IsBad() && remoteFile != FileSystem::RemoteFileId::Invalid) {
        OpenAs(remoteFile, GetLeaf(inode, fileTree), fileTree);
        return {};
    }
    writer << MessageType::ResponseOpenDir;
    writer << requestId;
    if (reader.IsBad()) {
        writer << EIO;
        return {};
    }

    Leaf& leaf = GetLeaf(inode, fileTree);
    leaf.AddRef();

    auto file = std::make_unique<FileSystem::NativeFile>(leaf.GetFullPath());
    file->Open();
    if (!file->IsOpened()) {
        writer << errno;
        // No releasedir comes for it.
        fileTree.GetServerFiles().ReleaseReferences(leaf, 1);
        return {};
    }

    leaf.Server().NoteListing(1);
    writer << 0; // No error
    const auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file));
    leaf.Server().NoteOpened(handle);
    writer << fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Register(handle);

    return {};
}

} // namespace FastTransport::TaskQueue
