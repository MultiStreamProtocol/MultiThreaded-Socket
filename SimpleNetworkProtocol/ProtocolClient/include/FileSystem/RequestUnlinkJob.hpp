#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <string>

#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// unlink, or rmdir when `directory` is set. The server replies with ResponseUnlink.
class RequestUnlinkJob : public FuseNetworkJob {
public:
    RequestUnlinkJob(fuse_req_t request, fuse_ino_t parent, std::string&& name, bool directory);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    fuse_req_t _request;
    fuse_ino_t _parent;
    std::string _name;
    bool _directory;
};
} // namespace FastTransport::TaskQueue
