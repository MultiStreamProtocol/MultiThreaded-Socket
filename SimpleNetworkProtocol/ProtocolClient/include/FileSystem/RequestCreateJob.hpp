#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/types.h>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Creates and opens a regular file. The server replies with ResponseCreate.
class RequestCreateJob : public FuseNetworkJob {
public:
    struct Params {
        mode_t mode;
        uid_t uid;
        gid_t gid;
    } __attribute__((aligned(16)));

    RequestCreateJob(FileSystem::WaitingRequest request, fuse_ino_t parent, std::string&& name, const fuse_file_info& fileInfo, const Params& params);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _parent;
    std::string _name;
    fuse_file_info _fileInfo;
    Params _params;
};
} // namespace FastTransport::TaskQueue
