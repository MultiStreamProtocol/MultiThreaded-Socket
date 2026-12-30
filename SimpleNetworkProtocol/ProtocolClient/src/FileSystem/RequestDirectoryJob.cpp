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

RequestDirectoryJob::RequestDirectoryJob(std::shared_ptr<FileSystem::Leaf> directory, std::unique_ptr<FuseNetworkJob> then)
    : _directory(std::move(directory))
    , _then(std::move(then))
{
}

std::unique_ptr<RequestDirectoryJob> RequestDirectoryJob::CreatePart(FileSystem::Leaf& directory, std::unique_ptr<FuseNetworkJob> then)
{
    auto after = directory.Directory().TakeNextPart();
    if (!after) {
        return nullptr;
    }
    auto job = std::make_unique<RequestDirectoryJob>(directory.shared_from_this(), std::move(then));
    job->_after = std::move(*after);
    job->_inParts = true;
    return job;
}

std::unique_ptr<RequestDirectoryJob> RequestDirectoryJob::CreatePartsForListing(FileSystem::Leaf& directory)
{
    auto parts = directory.Directory().TakePartsForListing();
    std::unique_ptr<RequestDirectoryJob> job;
    for (; parts.count > 0; --parts.count) {
        job = std::make_unique<RequestDirectoryJob>(directory.shared_from_this(), std::move(job));
        job->_inParts = true;
        job->_goesOn = true;
    }
    if (job != nullptr) {
        job->_after = std::move(parts.after);
        job->_goesOn = false;
    }
    return job;
}

std::unique_ptr<RequestDirectoryJob> RequestDirectoryJob::CreateAhead(FileSystem::FileTree& tree)
{
    auto directory = tree.GetClientSession().GetDirectoryReadAhead().TakeNext();
    if (directory == nullptr) {
        return nullptr;
    }
    auto job = std::make_unique<RequestDirectoryJob>(std::move(directory));
    job->_ahead = true;
    return job;
}

FuseNetworkJob::Message RequestDirectoryJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestDirectoryJob::ExecuteMain");
    SetNext(_ahead ? CreateAhead(*GetTree()) : std::move(_then));
    // A listing may wait for a part.
    if (_directory->IsDetached() && !_inParts) {
        GetTree()->GetClientSession().GetDirectoryReadAhead().NoteAnswered(*_directory, false);
        return {};
    }
    const std::uint64_t serverInode = _directory->GetParent() == nullptr && !_directory->IsDetached() ? FileSystem::RootInode : _directory->GetServerInode();
    TRACER() << "Execute"
             << " directory: " << serverInode
             << " after: " << _after
             << " goes on: " << _goesOn;

    NoteRequestSent();
    // As a listing (RequestReadDirPlusJob).
    OvertakeOthers(_directory.get());
    if (Overtakes()) {
        GetTree()->GetClientSession().NoteOvertakes(GetRequestId());
    }
    writer << MessageType::RequestDirectory;
    writer << GetRequestId();
    writer << serverInode;
    writer << _ahead;
    writer << _inParts;
    writer << _goesOn;
    writer << _after;

    return {};
}

} // namespace FastTransport::TaskQueue
