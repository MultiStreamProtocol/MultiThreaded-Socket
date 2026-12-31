#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/types.h>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// mkdir (mode has S_IFDIR), symlink (S_IFLNK) and mknod. The server replies with a
// ResponseLookup message for the new entry.
class RequestMknodJob : public FuseNetworkJob {
public:
    struct Params {
        mode_t mode;
        dev_t rdev;
        uid_t uid;
        gid_t gid;
    } __attribute__((aligned(32)));

    // `linkTarget`: of a symbolic link, else empty.
    RequestMknodJob(FileSystem::WaitingRequest request, fuse_ino_t parent, std::string&& name, const Params& params, std::string linkTarget);
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override;
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _parent;
    std::string _name;
    Params _params;
    std::string _linkTarget;
};
} // namespace FastTransport::TaskQueue
