#include "RequestFileAheadJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <memory>
#include <stop_token>
#include <utility>

#include "ClientLeaf.hpp"
#include "FailBlockCacheJob.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RequestReadFileJob.hpp"
#include "RequestReleaseAheadJob.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestFileAheadJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestFileAheadJob::RequestFileAheadJob(std::shared_ptr<FileSystem::Leaf> leaf)
    : _leaf(std::move(leaf))
{
}

FuseNetworkJob::Message RequestFileAheadJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestFileAheadJob::ExecuteMain");
    auto& session = GetTree()->GetClientSession();
    const auto remoteFile = session.NewAheadFileId();
    const auto inode = FileInodeOf(*_leaf);
    TRACER() << "Execute"
             << " inode: " << inode
             << " remoteFile: " << remoteFile;
    if (!_leaf->CanOpenLocally()) {
        // Removed meanwhile. The reads that wait for the block ask themselves.
        AddCacheJob(std::make_unique<FailBlockCacheJob>(inode, 0, ESTALE, remoteFile));
        SetNext(std::make_unique<RequestReleaseAheadJob>(_leaf));
        return {};
    }

    OvertakeOthers(_leaf.get());
    writer << MessageType::RequestOpen;
    writer << NoWaitingRequest;
    writer << _leaf->GetServerInode();
    writer << std::int32_t { O_RDONLY };
    writer << remoteFile;
    session.NoteFileOpened(remoteFile, { .serverInode = _leaf->GetServerInode(), .flags = O_RDONLY, .directory = false, .request = GetRequestId() });
    session.GetFileReadAhead().NoteHandle(remoteFile, { .handle = session.NewFileHandle(remoteFile, 0), .leaf = _leaf });
    SetNext(std::make_unique<RequestReadFileJob>(nullptr, _leaf, inode, static_cast<std::size_t>(FileSystem::Leaf::BlockSize), 0, 0, remoteFile));
    return {};
}

} // namespace FastTransport::TaskQueue
