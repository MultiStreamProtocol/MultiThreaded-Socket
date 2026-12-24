#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <sys/types.h>

#include "MessageReader.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

class ResponseReadFileJob : public ResponseFuseNetworkJob {
    using Reader = Protocol::MessageReader;

public:
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;
    // Reads the request from the message; before GetWriterPacketsNeeded and
    // ExecuteResponse.
    void ReadRequest();
    // Send packets the reply needs: the header and the data.
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const;
    ResponseFuseNetworkJob::Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;

private:
    fuse_req_t _request = nullptr;
    fuse_ino_t _inode = 0;
    std::size_t _size = 0;
    off_t _offset = 0;
    off_t _skipped = 0;
    FileSystem::RemoteFileId _remoteFile = FileSystem::RemoteFileId::Invalid;
};
} // namespace FastTransport::TaskQueue
