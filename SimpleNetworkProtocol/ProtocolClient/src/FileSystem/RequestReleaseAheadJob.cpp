#include "RequestReleaseAheadJob.hpp"
#include <Tracy.hpp>

#include <stop_token>

#include "FileTree.hpp"
#include "Leaf.hpp"
#include "MessageType.hpp"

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
    OvertakeOthers(leaf.get());
    writer << MessageType::RequestRelease;
    writer << NoWaitingRequest;
    writer << leaf->GetServerInode();
    writer << _remoteFile;
    writer << handle;
    return {};
}

} // namespace FastTransport::TaskQueue
