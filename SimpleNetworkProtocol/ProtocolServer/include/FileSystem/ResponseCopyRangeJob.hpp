#pragma once

#include <cstddef>
#include <cstdint>
#include <ctime>
#include <sys/types.h>

#include "MessageReader.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseDiskJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Copies bytes from one open file to another (copy_file_range) and replies with
// their number, which may be less than asked for, and the new size of the file.
class ResponseCopyRangeJob : public ResponseDiskJob {
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;

public:
    void ReadRequest() override;
    [[nodiscard]] std::size_t GetWriterPacketsNeeded(std::size_t /*payloadSize*/) const override { return 1; }
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
    [[nodiscard]] bool ChangesFiles() const override { return true; }

private:
    std::uint64_t _copyId = 0;
    FileSystem::RemoteFileId _from = FileSystem::RemoteFileId::Invalid;
    off_t _fromOffset = 0;
    FileSystem::RemoteFileId _to = FileSystem::RemoteFileId::Invalid;
    off_t _toOffset = 0;
    std::uint64_t _length = 0;
    timespec _mtime {};
};
} // namespace FastTransport::TaskQueue
