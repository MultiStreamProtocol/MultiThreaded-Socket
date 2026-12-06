#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <sys/types.h>
#include <vector>

#include "FuseNetworkJob.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Sends data to write at `offset` through an open server handle. The server
// replies with ResponseWrite.
class RequestWriteJob : public FuseNetworkJob {
public:
    RequestWriteJob(fuse_req_t request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t offset, std::shared_ptr<const std::vector<std::byte>> data);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override;

private:
    fuse_req_t _request;
    fuse_ino_t _inode;
    FileSystem::RemoteFileId _remoteFile;
    off_t _offset;
    std::shared_ptr<const std::vector<std::byte>> _data;
};
} // namespace FastTransport::TaskQueue
