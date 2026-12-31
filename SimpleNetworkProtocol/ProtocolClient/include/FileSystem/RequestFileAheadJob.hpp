#pragma once

#include <cstdint>
#include <memory>
#include <stop_token>

#include "FuseNetworkJob.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Opens a small file for the client itself and asks for its first block, which is
// InFlight (ReadFileAheadJob). The answer closes the file (RequestReleaseAheadJob).
class RequestFileAheadJob : public FuseNetworkJob {
public:
    // `fetchId`: CacheIndex::AddFetch of the block.
    RequestFileAheadJob(std::shared_ptr<FileSystem::Leaf> leaf, std::uint64_t fetchId);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    void OnFailed() override { Drop(FileSystem::RemoteFileId::Invalid); }

private:
    // The reads that wait for the block ask themselves.
    void Drop(FileSystem::RemoteFileId remoteFile);

    std::shared_ptr<FileSystem::Leaf> _leaf;
    std::uint64_t _fetchId;
};

} // namespace FastTransport::TaskQueue
