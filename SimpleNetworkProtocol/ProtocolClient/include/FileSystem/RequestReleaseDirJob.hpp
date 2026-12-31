#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

class RequestReleaseDirJob : public FuseNetworkJob {
public:
    RequestReleaseDirJob(FileSystem::WaitingRequest request, fuse_ino_t inode, FileHandle* handle);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    FileHandle* _handle;
};
} // namespace FastTransport::TaskQueue
