#include "FuseNetworkJob.hpp"

#include <cassert>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <optional>
#include <utility>

#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "MessageType.hpp"
#include "PendingRequests.hpp"
#include "RequestLog.hpp"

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

void FuseNetworkJob::FailWaiting(std::uint64_t requestId, int error) const
{
    if (auto request = _pendingRequests->Take(requestId); request != nullptr) {
        // The process may be gone by now.
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), error));
    }
}

std::uint64_t FuseNetworkJob::WaitForAnswer(FileSystem::WaitingRequest request) const
{
    if (request == nullptr) {
        return NoWaitingRequest;
    }
    assert(_pendingRequests != nullptr);
    _pendingRequests->Add(_requestId, std::move(request));
    return _requestId;
}

void FuseNetworkJob::NoteRequestSent()
{
    if (_tree != nullptr) {
        _tree->GetClientSession().NoteRequestSent(_requestId);
    }
}

void FuseNetworkJob::NoteInodeSent(fuse_ino_t inode)
{
    if (_tree != nullptr) {
        _tree->GetClientSession().NoteInodeSent(_requestId, inode);
    }
}

void FuseNetworkJob::NoteSetAttrSent(std::optional<std::uintmax_t> truncate, bool setsMtime)
{
    if (_tree != nullptr) {
        _tree->GetClientSession().NoteSetAttrSent(_requestId, truncate, setsMtime);
    }
}

void FuseNetworkJob::KeepOrder(FileSystem::Leaf* leaf) const noexcept
{
    if (leaf != nullptr) {
        leaf->Client().NoteRequest(_requestId);
        leaf->Client().NoteFixedRequest(_requestId);
    }
}

void FuseNetworkJob::KeepFileOrder(FileSystem::Leaf& leaf) const
{
    leaf.Client().NoteRequest(_requestId);
    if (_requests == nullptr) {
        leaf.Client().NoteFixedRequest(_requestId);
        return;
    }
    auto& changes = leaf.Client().GetChanges();
    while (!changes.empty() && !_requests->IsPending(changes.front())) {
        changes.pop_front();
    }
    leaf.Client().NoteChange(_requestId);
}

bool FuseNetworkJob::HurryChanges(FileSystem::Leaf& leaf)
{
    if (_requests == nullptr || _tree == nullptr || !MayOvertakeSince(leaf.Client().GetLastFixedRequest())) {
        return false;
    }
    auto& changes = leaf.Client().GetChanges();
    std::erase_if(changes, [this](std::uint64_t request) { return !_requests->IsPending(request); });
    if (!changes.empty()) {
        // Changes made by another name of the file would lose their order.
        const auto& attributes = leaf.Client().GetAttributes();
        if (!attributes || attributes->nlink != 1) {
            return false;
        }
        if (changes.front() == leaf.Client().GetCreateRequest() && (leaf.GetParent() == nullptr || !MayOvertakeSince(leaf.GetParent()->Client().GetLastNamesRequest()))) {
            // The server may not have the directory yet.
            return false;
        }
    }
    std::vector<std::uint64_t> needed(changes.begin(), changes.end());
    if ((!needed.empty() && !_requests->OthersWait(needed)) || !_requests->Hurry(needed)) {
        return false;
    }
    _needed = std::move(needed);
    Overtake();
    return true;
}

void FuseNetworkJob::KeepNamesOrder(FileSystem::Leaf* directory, bool known) const noexcept
{
    KeepOrder(directory);
    if (directory != nullptr && !known) {
        directory->Client().NoteNamesRequest(_requestId);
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
    return _tree != nullptr && _tree->GetClientSession().GetRequestOrder().IsDone(request);
}

void FuseNetworkJob::OvertakeOthers(FileSystem::Leaf* leaf) noexcept
{
    if (leaf != nullptr && MayOvertakeSince(leaf->Client().GetLastRequest())) {
        Overtake();
    } else if (leaf != nullptr) {
        leaf->Client().NoteRequest(_requestId);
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
