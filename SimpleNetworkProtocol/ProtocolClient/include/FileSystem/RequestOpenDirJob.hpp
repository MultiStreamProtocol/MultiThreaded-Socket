#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

class RequestOpenDirJob : public FuseNetworkJob {
public:
    RequestOpenDirJob(FileSystem::WaitingRequest request, fuse_ino_t inode, struct fuse_file_info* fileInfo);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    // The server is told, and the application need not wait.
    void OpenLocally(Writer& writer);

    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    fuse_file_info _fileInfo;
    // What is in the directory was asked for just before.
    bool _afterContent = false;
};
} // namespace FastTransport::TaskQueue
