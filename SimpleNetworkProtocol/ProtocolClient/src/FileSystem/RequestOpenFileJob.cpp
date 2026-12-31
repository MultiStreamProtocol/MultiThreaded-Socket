#include "RequestOpenJob.hpp"
#include <Tracy.hpp>

#include <chrono>
#include <cstdint>
#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <utility>

#include "ClientLeaf.hpp"
#include "DirectWrites.hpp"
#include "FileHandle.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ReadFileAheadJob.hpp"
#include "RemoteFileHandle.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestOpenJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestOpenJob::RequestOpenJob(FileSystem::WaitingRequest request, fuse_ino_t inode, fuse_file_info* fileInfo)
    : _request(std::move(request))
    , _inode(inode)
    , _fileInfo(*fileInfo)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestOpenJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestOpenJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " inode: " << _inode
             << " fileInfo: " << &_fileInfo;
    NoteUsed(_inode);
    auto* const leaf = GetTree() != nullptr ? ToClientLeaf(_inode) : nullptr;
    OvertakeOthers(leaf);
    if (leaf != nullptr && (_fileInfo.flags & O_ACCMODE) == O_RDONLY) { // NOLINT(bugprone-signed-bitwise)
        ReadAhead(*leaf);
    }
    if (leaf != nullptr && leaf->CanOpenLocally()) {
        if (!Overtakes()) {
            // An fsync may need the handle.
            KeepFileOrder(*leaf);
        }
        const auto remoteFile = GetTree()->GetClientSession().NewClientFileId();
        WriteRequest(writer, NoWaitingRequest, remoteFile);
        GetTree()->GetClientSession().NoteFileOpened(remoteFile, { .serverInode = leaf->GetServerInode(), .flags = _fileInfo.flags, .directory = false, .request = GetRequestId() });
        ReplyLocally(*leaf, remoteFile);
        return {};
    }

    if (leaf != nullptr) {
        GetTree()->GetClientSession().NoteOpenSent(GetRequestId(), leaf->Client().GetFailedWrites(), leaf->GetServerInode());
    }
    if (GetTree() != nullptr) {
        GetTree()->GetClientSession().NoteOpenFlags(GetRequestId(), _fileInfo.flags);
    }
    WriteRequest(writer, WaitForAnswer(std::move(_request)), FileSystem::RemoteFileId::Invalid);
    return {};
}

void RequestOpenJob::ReadAhead(FileSystem::Leaf& leaf)
{
    auto& ahead = GetTree()->GetClientSession().GetFileReadAhead();
    ahead.NoteOpened(leaf, std::chrono::steady_clock::now());
    while (auto next = ahead.TakeNext()) {
        AddCacheJob(std::make_unique<ReadFileAheadJob>(std::move(next)));
    }
}

void RequestOpenJob::WriteRequest(Writer& writer, std::uint64_t requestId, FileSystem::RemoteFileId remoteFile) const
{
    writer << MessageType::RequestOpen;
    writer << requestId;
    writer << ToServerInode(_inode);
    const std::int32_t flags = _fileInfo.flags;
    writer << flags;
    writer << remoteFile;
}

void RequestOpenJob::ReplyLocally(FileSystem::Leaf& leaf, FileSystem::RemoteFileId remoteFile)
{
    TRACER() << "Reply before the server"
             << " request: " << _request
             << " remoteFile: " << remoteFile;
    // What the application does with the file is sent after the open, so the
    // server knows the ID by then.
    _fileInfo.fh = reinterpret_cast<std::uint64_t>(GetTree()->GetClientSession().NewFileHandle(remoteFile, leaf.Client().GetFailedWrites())); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    // Close has nothing to report: the kernel need not ask.
    _fileInfo.noflush = (_fileInfo.flags & O_ACCMODE) == O_RDONLY ? 1 : 0; // NOLINT(bugprone-signed-bitwise)
    // The client tells the kernel when someone else changes the file.
    _fileInfo.keep_cache = leaf.Client().TakeKernelPagesStale() ? 0 : 1;
    SetDirectWrites(_fileInfo);
    FUSE_ASSERT_REPLY(fuse_reply_open(FUSE_UNTRACK(_request), &_fileInfo));
}

} // namespace FastTransport::TaskQueue
