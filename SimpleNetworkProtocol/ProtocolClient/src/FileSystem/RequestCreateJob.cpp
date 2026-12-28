#include "RequestCreateJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>

#include "ClientLeaf.hpp"
#include "DirectWrites.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestCreateJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestCreateJob::RequestCreateJob(fuse_req_t request, fuse_ino_t parent, std::string&& name, const fuse_file_info& fileInfo, const Params& params)
    : _request(request)
    , _parent(parent)
    , _name(std::move(name))
    , _fileInfo(fileInfo)
    , _params(params)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestCreateJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestCreateJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name
             << " mode: " << _params.mode;

    const timespec now = LocalChanges::Now();
    const auto remoteFile = GetTree() != nullptr ? GetTree()->GetClientSession().NewClientFileId() : FileSystem::RemoteFileId::Invalid;
    std::uint64_t newInode = 0;
    fuse_req_t request = _request;
    constexpr mode_t PermissionBits = 07777;
    auto* const parent = LocalChanges::ToLeaf(GetTree(), _parent);
    // What had the name before may still have it on the server.
    const bool nameIsFree = parent != nullptr && !GetTree()->GetClientSession().IsNameChanging(*parent, _name);
    const auto entry = LocalChanges::Create(GetTree(), _parent, { .name = _name, .mode = S_IFREG | (_params.mode & PermissionBits), .uid = _params.uid, .gid = _params.gid }, now, GetChange()); // NOLINT(bugprone-signed-bitwise)
    if (entry) {
        const auto& leaf = *GetChange().leaf;
        newInode = leaf.GetServerInode();
        GetTree()->GetClientSession().NoteFileOpened(remoteFile, { .serverInode = newInode, .flags = _fileInfo.flags, .directory = false, .request = GetRequestId() });
        request = nullptr;
        GetContext().Need(*GetChange().parent);
        GetContext().createdInode = newInode;
        GetContext().createdFile = remoteFile;
    } else {
        // A new entry changes the directory's times.
        InvalidateAttributes(GetTree(), _parent);
        if (GetTree() != nullptr) {
            newInode = GetTree()->GetClientSession().NewClientInode();
            GetTree()->GetClientSession().NoteOpenFlags(GetRequestId(), _fileInfo.flags);
        }
    }

    if (entry && nameIsFree) {
        KeepNamesOrder(parent, true);
        KeepFileOrder(*GetChange().leaf);
        GetChange().leaf->Client().NoteCreateRequest(GetRequestId());
    } else {
        NoteCreates(parent, GetChange().leaf.get());
    }
    writer << MessageType::RequestCreate;
    writer << WaitForAnswer(request);
    writer << ToServerInode(_parent);
    writer << _name;
    const std::int32_t flags = _fileInfo.flags;
    writer << flags;
    writer << _params.mode;
    writer << _params.uid;
    writer << _params.gid;
    writer << newInode;
    writer << remoteFile;
    writer << now;
    LogRequest(writer);

    if (entry) {
        _fileInfo.fh = reinterpret_cast<std::uint64_t>(GetTree()->GetClientSession().NewFileHandle(remoteFile, 0)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        SetDirectWrites(_fileInfo);
        TRACER() << "created on the client" << " request: " << _request;
        auto* const waiting = std::exchange(_request, nullptr);
        FUSE_ASSERT_REPLY(fuse_reply_create(FUSE_UNTRACK(waiting), &*entry, &_fileInfo));
    }

    return {};
}

} // namespace FastTransport::TaskQueue
