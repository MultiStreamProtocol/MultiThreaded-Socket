#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <string>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// getxattr(2), or listxattr(2) if the name is empty.
class RequestGetXattrJob : public FuseNetworkJob {
public:
    // `size`: of the application's buffer; 0 asks only how large it has to be.
    // `listTrusted`: the list may name trusted.* attributes.
    RequestGetXattrJob(FileSystem::WaitingRequest request, fuse_ino_t inode, std::string name, std::size_t size, bool listTrusted);
    // Replies if the client knows that the file has none. For any thread: on the
    // thread of FUSE it saves the way to the main queue, which is most of the time
    // of an `ls -l`.
    static bool ReplyIfNone(FileSystem::WaitingRequest& request, fuse_ino_t inode, const std::string& name, std::size_t size);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    std::string _name;
    std::size_t _size;
    bool _listTrusted;
};
} // namespace FastTransport::TaskQueue
