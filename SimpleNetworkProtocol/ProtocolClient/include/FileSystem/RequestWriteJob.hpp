#pragma once

#include <cstddef>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <sys/types.h>
#include <vector>

#include "FuseNetworkJob.hpp"
#include "ITaskScheduler.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Sends data to write at `offset` through an open server handle, and tells the
// application at once that it is written, unless too much is on its way
// (UnsyncedChanges). What the client asks of the file later reaches the server
// after it. The server replies with ResponseWrite.
class RequestWriteJob : public FuseNetworkJob {
public:
    RequestWriteJob(ITaskScheduler& scheduler, fuse_req_t request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t offset, std::shared_ptr<const std::vector<std::byte>> data);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override;

private:
    std::reference_wrapper<ITaskScheduler> _scheduler;
    fuse_req_t _request;
    fuse_ino_t _inode;
    FileSystem::RemoteFileId _remoteFile;
    off_t _offset;
    std::shared_ptr<const std::vector<std::byte>> _data;
};
} // namespace FastTransport::TaskQueue
