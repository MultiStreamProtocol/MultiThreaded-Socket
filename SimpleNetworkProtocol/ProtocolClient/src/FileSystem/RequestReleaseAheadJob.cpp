#include "RequestReleaseAheadJob.hpp"
#include <Tracy.hpp>

#include <chrono>
#include <memory>
#include <stop_token>
#include <utility>

#include "FileTree.hpp"
#include "Leaf.hpp"
#include "MessageType.hpp"
#include "ReadFileAheadJob.hpp"

namespace FastTransport::TaskQueue {

RequestReleaseAheadJob::RequestReleaseAheadJob(FileSystem::RemoteFileId remoteFile)
    : _remoteFile(remoteFile)
{
}

RequestReleaseAheadJob::RequestReleaseAheadJob(std::shared_ptr<FileSystem::Leaf> notOpened)
    : _notOpened(std::move(notOpened))
{
}

FuseNetworkJob::Message RequestReleaseAheadJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReleaseAheadJob::ExecuteMain");
    auto& ahead = GetTree()->GetClientSession().GetFileReadAhead();
    const auto [handle, leaf] = ahead.TakeHandle(_remoteFile);
    if (const auto& file = handle != nullptr ? leaf : _notOpened; file != nullptr) {
        ahead.NoteArrived(*file, std::chrono::steady_clock::now());
    }
    while (auto next = ahead.TakeNext()) {
        AddCacheJob(std::make_unique<ReadFileAheadJob>(std::move(next)));
    }
    if (handle == nullptr) {
        return {};
    }
    OvertakeOthers(leaf.get());
    writer << MessageType::RequestRelease;
    writer << NoWaitingRequest;
    writer << leaf->GetServerInode();
    writer << _remoteFile;
    GetTree()->GetClientSession().NoteFileClosing(*handle);
    return {};
}

} // namespace FastTransport::TaskQueue
