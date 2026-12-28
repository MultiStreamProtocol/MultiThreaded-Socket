#pragma once

#include <cstddef>
#include <cstdint>
#include <ctime>
#include <sys/types.h>
#include <utility>

#include "MessageReader.hpp"
#include "PayloadParts.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseDiskJob.hpp"
#include "WrittenPlace.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Writes the data of a RequestWrite message through an open handle and
// replies with the number of bytes written and the new file size.
class ResponseWriteJob : public ResponseDiskJob {
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;

public:
    void ReadRequest() override;
    [[nodiscard]] WrittenPlace GetWrittenPlace(FileTree& fileTree) const override;
    [[nodiscard]] std::size_t GetWriterPacketsNeeded(std::size_t /*payloadSize*/) const override { return 1; }
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
    [[nodiscard]] bool ChangesFiles() const override { return true; }
    [[nodiscard]] FollowUp TakeFollowUp() override { return std::move(_followUp); }

private:
    // It bypasses the page cache of the server.
    [[nodiscard]] bool IsDirect(FileTree& fileTree) const;

    std::uint64_t _writeId = 0;
    FileSystem::RemoteFileId _remoteFile = FileSystem::RemoteFileId::Invalid;
    off_t _offset = 0;
    timespec _mtime {};
    std::uint8_t _byUser = 0;
    // It goes to the file from the packets.
    Protocol::PayloadParts _data;
    FollowUp _followUp;
};
} // namespace FastTransport::TaskQueue
