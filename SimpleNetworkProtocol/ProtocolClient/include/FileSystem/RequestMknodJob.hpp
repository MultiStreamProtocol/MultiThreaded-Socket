#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/types.h>

#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// mkdir (mode has S_IFDIR) and mknod. The server replies with a
// ResponseLookup message for the new entry.
class RequestMknodJob : public FuseNetworkJob {
public:
    struct Params {
        mode_t mode;
        dev_t rdev;
        uid_t uid;
        gid_t gid;
    } __attribute__((aligned(32)));

    RequestMknodJob(fuse_req_t request, fuse_ino_t parent, std::string&& name, const Params& params);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    fuse_req_t _request;
    fuse_ino_t _parent;
    std::string _name;
    Params _params;
};
} // namespace FastTransport::TaskQueue
