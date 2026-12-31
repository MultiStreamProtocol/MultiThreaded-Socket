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
    // The client drops the block if it learns later of a change made before. A change made
    // after the answer cannot come before it: that message keeps the order.
    [[nodiscard]] bool IsAnswerForAnyOrder() const override { return true; }
    ResponseFuseNetworkJob::Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;

private:
    // What is asked for from _offset + _skipped on.
    [[nodiscard]] std::size_t GetReadSize() const;
    // The client's, sent back as it is.
    std::uint64_t _fetchId = 0;
    std::size_t _size = 0;
    off_t _offset = 0;
    off_t _skipped = 0;
    FileSystem::RemoteFileId _remoteFile = FileSystem::RemoteFileId::Invalid;
};
} // namespace FastTransport::TaskQueue
