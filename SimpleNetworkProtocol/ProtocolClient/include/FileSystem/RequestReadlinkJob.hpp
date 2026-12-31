#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// readlink(2). The client keeps the target as long as the attributes.
class RequestReadlinkJob : public FuseNetworkJob {
public:
    RequestReadlinkJob(FileSystem::WaitingRequest request, fuse_ino_t inode);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
};
} // namespace FastTransport::TaskQueue
