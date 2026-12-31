#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

class RequestReadDirJob : public FuseNetworkJob {
public:
    RequestReadDirJob(FileSystem::WaitingRequest request, fuse_ino_t inode, size_t size, off_t off, FileSystem::RemoteFileId remoteFile);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    size_t _size;
    off_t _off;
    FileSystem::RemoteFileId _remoteFile;
};
} // namespace FastTransport::TaskQueue
