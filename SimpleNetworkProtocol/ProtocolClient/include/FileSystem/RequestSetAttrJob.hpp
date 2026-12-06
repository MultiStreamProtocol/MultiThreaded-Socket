#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <sys/stat.h>

#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Changes mode, owner, size and times (FUSE_SET_ATTR_* in `toSet`). The
// server replies with a ResponseGetAttr message.
class RequestSetAttrJob : public FuseNetworkJob {
public:
    RequestSetAttrJob(fuse_req_t request, fuse_ino_t inode, const struct stat& attr, int toSet, FileSystem::RemoteFileId remoteFile);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    fuse_req_t _request;
    fuse_ino_t _inode;
    struct stat _attr;
    int _toSet;
    FileSystem::RemoteFileId _remoteFile;
};
} // namespace FastTransport::TaskQueue
