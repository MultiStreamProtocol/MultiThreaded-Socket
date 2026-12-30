#pragma once

#include "MessageReader.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::FileSystem {
class FileTree;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;
using FileSystem::FileTree;

class ResponseOpenDirJob : public ResponseFuseNetworkJob {
    using Reader = Protocol::MessageReader;

public:
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;

private:
    // Without an answer.
    static void OpenAs(FileSystem::RemoteFileId remoteFile, const Leaf& leaf, FileTree& fileTree);
};
} // namespace FastTransport::TaskQueue
