#pragma once

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <string>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// rename(2) / renameat2(2). The server replies with ResponseRename.
class RequestRenameJob : public FuseNetworkJob {
public:
    struct Names {
        fuse_ino_t parent;
        std::string name;
        fuse_ino_t newParent;
        std::string newName;
    } __attribute__((aligned(128)));

    RequestRenameJob(FileSystem::WaitingRequest request, Names&& names, std::uint32_t flags);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    // Whether the client could do it without waiting for the server.
    bool RenameLocally();
    void NoteContext();
    void WriteRequest(Writer& writer, std::uint64_t requestId) const;

    FileSystem::WaitingRequest _request;
    Names _names;
    std::uint32_t _flags;
};
} // namespace FastTransport::TaskQueue
