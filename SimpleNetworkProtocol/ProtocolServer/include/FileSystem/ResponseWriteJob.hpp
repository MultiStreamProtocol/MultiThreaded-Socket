#pragma once

#include <cstddef>

#include "MessageReader.hpp"
#include "ResponseDiskJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Writes the data of a RequestWrite message through an open handle and
// replies with the number of bytes written and the new file size.
class ResponseWriteJob : public ResponseDiskJob {
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;

public:
    // On its own thread, which writes the data too.
    void ReadRequest() override { }
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override { return 1; }
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
    [[nodiscard]] bool ChangesFiles() const override { return true; }
};
} // namespace FastTransport::TaskQueue
