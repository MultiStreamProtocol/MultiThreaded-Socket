#pragma once

#include <cstddef>
#include <cstdint>
#include <stop_token>
#include <sys/types.h>

#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseDiskJob.hpp"

namespace FastTransport::TaskQueue {

class ResponseReadFileJob : public ResponseDiskJob {
    using Reader = Protocol::MessageReader;

public:
    void ReadRequest() override;
    // The header and the data.
    [[nodiscard]] std::size_t GetWriterPacketsNeeded(std::size_t payloadSize) const override;
    ResponseFuseNetworkJob::Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;

private:
    // What is asked for from _offset + _skipped on.
    [[nodiscard]] std::size_t GetReadSize() const;
    std::uint64_t _requestId = NoWaitingRequest;
    std::uint64_t _inode = 0;
    std::size_t _size = 0;
    off_t _offset = 0;
    off_t _skipped = 0;
    FileSystem::RemoteFileId _remoteFile = FileSystem::RemoteFileId::Invalid;
};
} // namespace FastTransport::TaskQueue
