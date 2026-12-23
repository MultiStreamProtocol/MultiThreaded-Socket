#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <span>
#include <vector>

#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

class RequestForgetMultiJob : public FuseNetworkJob {
public:
    RequestForgetMultiJob(fuse_req_t request, std::span<fuse_forget_data> forgets);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    // Main queue: releases the client's references the kernel forgets
    // (client inodes) and returns what the server must forget, by server
    // inode: the lookups the client answered itself are left out (see
    // Leaf::AddLocalLookup). The root passes through unchanged.
    static std::vector<fuse_forget_data> ReleaseForgets(std::span<const fuse_forget_data> forgets);

private:
    fuse_req_t _request;
    std::vector<fuse_forget_data> _forgets;
};
} // namespace FastTransport::TaskQueue
