#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// readlink(2). The client keeps the target as long as the attributes.
class RequestReadlinkJob : public FuseNetworkJob {
public:
    RequestReadlinkJob(fuse_req_t request, fuse_ino_t inode);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    fuse_req_t _request;
    fuse_ino_t _inode;
};
} // namespace FastTransport::TaskQueue
