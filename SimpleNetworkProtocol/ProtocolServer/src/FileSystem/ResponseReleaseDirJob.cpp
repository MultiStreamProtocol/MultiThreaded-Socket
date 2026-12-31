#include "ResponseReleaseDirJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <stop_token>

#include "FileHandle.hpp"
#include "Inode.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReleaseDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseReleaseDirJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReleaseDirJob::ExecuteResponse");
    TRACER() << "Execute";

    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t inode = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> requestId;
    reader >> inode;
    reader >> remoteFile;

    writer << MessageType::ResponseReleaseDir;
    writer << requestId;
    if (reader.IsBad()) {
        writer << EIO;
        writer << remoteFile;
        return {};
    }

    int error = 0;

    auto& leaf = GetLeaf(inode, fileTree);
    if (&leaf != &fileTree.GetServerFiles().GetStaleLeaf()) {
        leaf.Server().NoteListing(-1);
        FileSystem::ServerFiles::DropUnreferencedChildren(leaf);
    }
    fileTree.GetServerFiles().ReleaseReferences(leaf, 1);

    // Take the registry's owning shared_ptr. A duplicate or stale
    // ReleaseDir (ID already taken, or never issued) gets nullptr back and
    // must not touch the handle: reply EBADF instead.
    const auto owner = fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Take(remoteFile);

    if (inode == FileSystem::RootInode) {
        writer << error;
        writer << remoteFile;
        return {};
    }

    if (owner == nullptr) {
        TRACER() << "unknown handle " << remoteFile << ", replying EBADF";
        error = EBADF;
        writer << error;
        writer << remoteFile;
        return {};
    }

    if (owner->openError == 0 && owner->file2->Close() == -1) {
        error = errno;
        writer << error;
        writer << remoteFile;
        return {};
    }

    writer << error;
    writer << remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
