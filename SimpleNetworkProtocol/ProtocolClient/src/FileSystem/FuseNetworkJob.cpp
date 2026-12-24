#include "FuseNetworkJob.hpp"

#include <memory>
#include <utility>

#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Job.hpp"
#include "Leaf.hpp"

namespace FastTransport::TaskQueue {

void FuseNetworkJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // Accept is virtually dispatched on the runtime type of *job, so the
    // static type is guaranteed to be FuseNetworkJob: a static_cast cannot
    // lose the pointer the way `dynamic_cast<T*>(release())` could on a
    // null-cast failure.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<FuseNetworkJob> fuseNetworkJob(static_cast<FuseNetworkJob*>(job.release()));
    dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleFuseNetworkJob(std::move(fuseNetworkJob));
}

void FuseNetworkJob::NoteRequestSent(fuse_req_t request)
{
    if (_tree != nullptr) {
        _tree->NoteRequestSent(request);
    }
}

void FuseNetworkJob::NoteSetAttrSent(fuse_req_t request, std::optional<std::uintmax_t> truncate, bool setsMtime)
{
    if (_tree != nullptr) {
        _tree->NoteSetAttrSent(request, truncate, setsMtime);
    }
}

void FuseNetworkJob::KeepOrder(FileSystem::Leaf* leaf) const noexcept
{
    if (leaf != nullptr) {
        leaf->NoteRequest(_requestId);
    }
}

void FuseNetworkJob::KeepNamesOrder(FileSystem::Leaf* directory, bool known) const noexcept
{
    KeepOrder(directory);
    if (directory != nullptr && !known) {
        directory->NoteNamesRequest(_requestId);
    }
}

void FuseNetworkJob::NoteCreates(FileSystem::Leaf* directory, FileSystem::Leaf* leaf) const noexcept
{
    KeepNamesOrder(directory, leaf != nullptr);
    if (leaf != nullptr) {
        // Nothing can be looked up in a directory the server does not have.
        KeepNamesOrder(leaf, false);
    }
}

bool FuseNetworkJob::MayOvertakeSince(std::uint64_t request) const noexcept
{
    return _tree != nullptr && _tree->GetRequestOrder().IsDone(request);
}

void FuseNetworkJob::OvertakeOthers(FileSystem::Leaf* leaf) noexcept
{
    if (leaf != nullptr && MayOvertakeSince(leaf->GetLastRequest())) {
        Overtake();
    } else {
        KeepOrder(leaf);
    }
}

void FuseNetworkJob::LogRequest(Writer& writer)
{
    if (const Log log = std::exchange(_log, {}); log) {
        log(writer);
    }
}

void FuseNetworkJob::InitReader(Reader&& reader)
{
    _reader = std::move(reader);
}

FuseNetworkJob::Reader& FuseNetworkJob::GetReader()
{
    return _reader;
}

FuseNetworkJob::Message FuseNetworkJob::GetFreeReadPackets()
{
    return _reader.GetPackets();
}

} // namespace FastTransport::TaskQueue
