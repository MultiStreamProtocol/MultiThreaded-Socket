#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// fsync(2): the server gets it after every write sent before, and answers when
// the file is on its disk.
class RequestFsyncJob : public FuseNetworkJob {
public:
    RequestFsyncJob(fuse_req_t request, fuse_ino_t inode, FileHandle* handle, bool dataOnly);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    fuse_req_t _request;
    fuse_ino_t _inode;
    FileHandle* _handle;
    bool _dataOnly;
};

} // namespace FastTransport::TaskQueue
