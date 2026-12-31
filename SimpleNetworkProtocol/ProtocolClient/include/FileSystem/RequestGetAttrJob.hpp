#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

class RequestGetAttrJob : public FuseNetworkJob {
public:
    RequestGetAttrJob(FileSystem::WaitingRequest request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    FileSystem::RemoteFileId _remoteFile;
};
} // namespace FastTransport::TaskQueue
