#include "RequestReleaseAheadJob.hpp"
#include <Tracy.hpp>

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

FuseNetworkJob::Message RequestReleaseAheadJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReleaseAheadJob::ExecuteMain");
    const auto [handle, leaf] = GetTree()->GetClientSession().GetFileReadAhead().TakeHandle(_remoteFile);
    if (handle == nullptr) {
        return {};
    }
    while (auto next = GetTree()->GetClientSession().GetFileReadAhead().TakeNext()) {
        AddCacheJob(std::make_unique<ReadFileAheadJob>(std::move(next)));
    }
    OvertakeOthers(leaf.get());
    writer << MessageType::RequestRelease;
    writer << NoWaitingRequest;
    writer << leaf->GetServerInode();
    writer << _remoteFile;
    writer << handle;
    return {};
}

} // namespace FastTransport::TaskQueue
