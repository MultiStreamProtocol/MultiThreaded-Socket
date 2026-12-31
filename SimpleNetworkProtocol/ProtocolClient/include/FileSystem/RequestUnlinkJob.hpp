#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <string>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// unlink, or rmdir when `directory` is set. The server replies with ResponseUnlink.
class RequestUnlinkJob : public FuseNetworkJob {
public:
    RequestUnlinkJob(FileSystem::WaitingRequest request, fuse_ino_t parent, std::string&& name, bool directory);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _parent;
    std::string _name;
    bool _directory;
};
} // namespace FastTransport::TaskQueue
