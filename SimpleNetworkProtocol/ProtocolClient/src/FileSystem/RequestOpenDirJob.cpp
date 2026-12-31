#include "RequestOpenDirJob.hpp"
#include <Tracy.hpp>

#include <chrono>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "PendingRequests.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestDirectoryJob.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestOpenDirJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestOpenDirJob::RequestOpenDirJob(FileSystem::WaitingRequest request, fuse_ino_t inode, fuse_file_info* fileInfo)
    : _request(std::move(request))
    , _inode(inode)
    , _fileInfo(*fileInfo)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestOpenDirJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestOpenDirJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " inode: " << _inode
             << " fileInfo: " << &_fileInfo;
    NoteUsed(_inode);

    if (auto* const leaf = LocalChanges::ToLeaf(GetTree(), _inode); leaf != nullptr) {
        if (!_afterContent) {
            // What is in it first, so that the client can answer the listing. Then this again.
            if (auto content = RequestDirectoryJob::CreatePart(*leaf); content != nullptr) {
                auto open = std::make_unique<RequestOpenDirJob>(std::move(_request), _inode, &_fileInfo);
                open->_afterContent = true;
                content->SetThen(std::move(open));
                SetNext(std::move(content));
                return {};
            }
        }
        GetTree()->GetClientSession().GetDirectoryReadAhead().NoteOpened(*leaf, std::chrono::steady_clock::now());
        SetNext(RequestDirectoryJob::CreateAhead(*GetTree()));
        if (!leaf->IsDetached() && leaf->Directory().ChildrenKnown()) {
            OpenLocally(writer);
            return {};
        }
    }
    if (GetTree() != nullptr) {
        GetTree()->GetClientSession().NoteOpenSent(GetRequestId(), 0, ToServerInode(_inode));
        GetTree()->GetClientSession().NoteOpenFlags(GetRequestId(), _fileInfo.flags);
    }
    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));
    writer << MessageType::RequestOpenDir;
    writer << WaitForAnswer(std::move(_request));
    writer << ToServerInode(_inode);
    writer << FileSystem::RemoteFileId::Invalid;

    return {};
}

void RequestOpenDirJob::OpenLocally(Writer& writer)
{
    auto& session = GetTree()->GetClientSession();
    const auto serverInode = ToServerInode(_inode);
    // An fsync or a listing the client cannot answer needs it.
    const auto remoteFile = session.NewClientFileId();
    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));
    writer << MessageType::RequestOpenDir;
    writer << NoWaitingRequest;
    writer << serverInode;
    writer << remoteFile;
    session.NoteFileOpened(remoteFile, { .serverInode = serverInode, .flags = _fileInfo.flags, .directory = true, .request = GetRequestId() });
    _fileInfo.fh = reinterpret_cast<std::uint64_t>(session.NewFileHandle(remoteFile, 0)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    FUSE_ASSERT_REPLY(fuse_reply_open(FUSE_UNTRACK(_request), &_fileInfo));
}

} // namespace FastTransport::TaskQueue
