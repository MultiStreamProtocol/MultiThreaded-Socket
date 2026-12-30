#pragma once

#include <stop_token>

#include "FuseNetworkJob.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::TaskQueue {

// Closes a file the client opened for itself (RequestFileAheadJob). Not sooner than its data
// came: the server reads on another thread, which would not find the handle.
class RequestReleaseAheadJob : public FuseNetworkJob {
public:
    explicit RequestReleaseAheadJob(FileSystem::RemoteFileId remoteFile);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::RemoteFileId _remoteFile;
};

} // namespace FastTransport::TaskQueue
