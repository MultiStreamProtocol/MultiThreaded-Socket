#pragma once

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
    explicit RequestFileAheadJob(std::shared_ptr<FileSystem::Leaf> leaf);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
};

} // namespace FastTransport::TaskQueue
