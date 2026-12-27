#include "ResponseReleaseJob.hpp"
#include <Tracy.hpp>

#include <cassert>
#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <stop_token>

#include "FileHandle.hpp"
#include "Inode.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReleaseJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseReleaseJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReleaseJob::ExecuteResponse");
    TRACER() << "Execute";

    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t inode = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    const FileSystem::FileHandle* handle = nullptr;
    reader >> requestId;
    reader >> inode;
    reader >> remoteFile;
    reader >> handle;

    writer << MessageType::ResponseRelease;
    writer << requestId;
    if (reader.IsBad()) {
        writer << EIO;
        writer << handle;
        return {};
    }

    int error = 0;

    auto& leaf = GetLeaf(inode, fileTree);
    // Before the release, which may free the Leaf.
    const std::filesystem::path path = leaf.GetFullPath();
    fileTree.GetServerFiles().ReleaseReferences(leaf, 1);

    if (inode == FileSystem::RootInode) {
        assert(false);
        writer << error;
        writer << handle;
        return {};
    }

    // Take the registry's owning shared_ptr; if an in-flight Read on the
    // disk thread still holds an Acquire'd copy, ~RemoteFileHandle is
    // deferred until that copy drops. Dropping `owner` here is the normal
    // path that closes the underlying file descriptor via ~NativeFile.
    // A duplicate or stale Release (unknown ID) is reported as EBADF.
    auto owner = fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Take(remoteFile);
    if (owner == nullptr) {
        TRACER() << "unknown handle " << remoteFile << ", replying EBADF";
        error = EBADF;
        writer << error;
        writer << handle;
        return {};
    }

    // Closing a handle open for writing raises IN_CLOSE_WRITE: mark the path
    // after the close (see OwnChanges). A read on the disk thread may still
    // hold the handle and close it later; that close is not an own change.
    // Closing a handle open for reading raises nothing: marking the path would
    // only hide someone else's change made at this moment.
    const auto* const file = dynamic_cast<const FileSystem::NativeFile*>(owner->file2.get());
    const bool writable = file != nullptr && file->IsOpenForWriting();
    owner.reset();
    if (writable) {
        fileTree.GetServerFiles().GetOwnChanges().Add(path);
    }

    writer << error;
    writer << handle;

    return {};
}

} // namespace FastTransport::TaskQueue
