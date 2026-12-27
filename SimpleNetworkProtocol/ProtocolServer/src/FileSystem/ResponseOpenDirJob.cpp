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

ResponseFuseNetworkJob::Message ResponseOpenDirJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseOpenDirJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t inode = 0;
    reader >> requestId;
    reader >> inode;

    TRACER() << "Execute"
             << " request: " << requestId;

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

    leaf.NoteListing(1);
    writer << 0; // No error
    const auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file));
    leaf.NoteOpened(handle);
    writer << fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Register(handle);

    return {};
}

} // namespace FastTransport::TaskQueue
