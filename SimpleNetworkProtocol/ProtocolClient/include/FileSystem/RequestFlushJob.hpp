#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// close(2) of a file open for writing: reports a confirmed write that failed on
// the server since. It does not wait for the writes still on their way: only
// fsync does.
class RequestFlushJob : public FuseNetworkJob {
public:
    RequestFlushJob(fuse_req_t request, fuse_ino_t inode, FileHandle* handle);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    fuse_req_t _request;
    fuse_ino_t _inode;
    FileHandle* _handle;
};

} // namespace FastTransport::TaskQueue
