#pragma once

#include "MessageReader.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Sets the file times the client set on its side (RequestSetTimes, sent by
// the client's FlushTimesJob). There is no reply.
class ResponseSetTimesJob : public ResponseFuseNetworkJob {
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;

public:
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
    [[nodiscard]] bool ChangesFiles() const override { return true; }
};
} // namespace FastTransport::TaskQueue
