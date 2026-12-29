#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <stop_token>
#include <vector>

#include "RemoteFileHandle.hpp"
#include "ResponseDiskJob.hpp"

namespace FastTransport::TaskQueue {

class ResponseFsyncJob : public ResponseDiskJob {
public:
    void ReadRequest() override;
    [[nodiscard]] std::span<const std::uint64_t> GetNeededRequests() const override { return _needed; }
    [[nodiscard]] std::size_t GetWriterPacketsNeeded(std::size_t /*payloadSize*/) const override { return 1; }
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;

private:
    // The client's, sent back as they are.
    std::uint64_t _request = 0;
    std::uint64_t _clientInode = 0;
    std::uint64_t _clientHandle = 0;
    FileSystem::RemoteFileId _remoteFile = FileSystem::RemoteFileId::Invalid;
    bool _dataOnly = false;
    // The changes of the file that were not answered yet.
    std::vector<std::uint64_t> _needed;
};

} // namespace FastTransport::TaskQueue
