#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "FuseNetworkJob.hpp"
#include "Leaf.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

class RequestReadFileJob : public FuseNetworkJob {
public:
    // `fetchId`: CacheIndex::AddFetch of the same range.
    RequestReadFileJob(std::uint64_t fetchId, std::shared_ptr<FileSystem::Leaf> leaf, size_t size, off_t offset, off_t skipped, FileSystem::RemoteFileId remoteFile);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    void OnFailed() override;

private:
    std::uint64_t _fetchId;
    std::shared_ptr<FileSystem::Leaf> _leaf;
    size_t _size;
    off_t _offset;
    off_t _skipped;
    FileSystem::RemoteFileId _remoteFile;
};
} // namespace FastTransport::TaskQueue
