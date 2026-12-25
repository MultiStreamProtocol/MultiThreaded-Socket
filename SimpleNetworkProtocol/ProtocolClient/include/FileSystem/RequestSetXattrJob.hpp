#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <optional>
#include <string>

#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// setxattr(2), or removexattr(2) without a value. The application waits for the
// server: only that knows whether its disk takes the attribute.
class RequestSetXattrJob : public FuseNetworkJob {
public:
    RequestSetXattrJob(fuse_req_t request, fuse_ino_t inode, std::string name, std::optional<std::string> value, int flags);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override;

private:
    fuse_req_t _request;
    fuse_ino_t _inode;
    std::string _name;
    std::optional<std::string> _value;
    int _flags;
};
} // namespace FastTransport::TaskQueue
