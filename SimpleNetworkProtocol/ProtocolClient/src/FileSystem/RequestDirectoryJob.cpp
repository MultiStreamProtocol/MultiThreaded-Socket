#include "RequestDirectoryJob.hpp"
#include <Tracy.hpp>

#include <memory>
#include <stop_token>
#include <utility>

#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestDirectoryJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestDirectoryJob::RequestDirectoryJob(std::shared_ptr<FileSystem::Leaf> directory)
    : _directory(std::move(directory))
{
}

FuseNetworkJob::Message RequestDirectoryJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestDirectoryJob::ExecuteMain");
    if (_directory->IsDetached()) {
        return {};
    }
    const std::uint64_t serverInode = _directory->GetParent() == nullptr ? FileSystem::RootInode : _directory->GetServerInode();
    TRACER() << "Execute"
             << " directory: " << serverInode;

    NoteRequestSent();
    // As a listing (RequestReadDirPlusJob).
    OvertakeOthers(_directory.get());
    if (Overtakes()) {
        GetTree()->GetClientSession().NoteOvertakes(GetRequestId());
    }
    writer << MessageType::RequestDirectory;
    writer << GetRequestId();
    writer << serverInode;

    return {};
}

} // namespace FastTransport::TaskQueue
