#pragma once

#include <memory>
#include <stop_token>

#include "FuseNetworkJob.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Closes a file the client opened for itself (RequestFileAheadJob). Not sooner than its data
// came: the server reads on another thread, which would not find the handle. Then it asks for
// the next ones.
class RequestReleaseAheadJob : public FuseNetworkJob {
public:
    explicit RequestReleaseAheadJob(FileSystem::RemoteFileId remoteFile);
    // The file was not opened: only the next one is asked for.
    explicit RequestReleaseAheadJob(std::shared_ptr<FileSystem::Leaf> notOpened);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::RemoteFileId _remoteFile = FileSystem::RemoteFileId::Invalid;
    std::shared_ptr<FileSystem::Leaf> _notOpened;
};

} // namespace FastTransport::TaskQueue
