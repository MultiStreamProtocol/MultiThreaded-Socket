#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <string>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// link(2): one more name for the file. The server replies as to mknod.
class RequestLinkJob : public FuseNetworkJob {
public:
    RequestLinkJob(FileSystem::WaitingRequest request, fuse_ino_t inode, fuse_ino_t parent, std::string&& name);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    fuse_ino_t _parent;
    std::string _name;
};
} // namespace FastTransport::TaskQueue
