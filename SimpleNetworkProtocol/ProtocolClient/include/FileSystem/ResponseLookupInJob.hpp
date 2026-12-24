#pragma once

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>

#include "MessageReader.hpp"
#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

class ResponseLookupInJob : public ResponseInFuseNetworkJob {
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;

public:
    // What a reply of ENOENT turns into.
    enum class NotFound : std::uint8_t {
        // lookup: a negative entry the kernel caches, so looking up a missing
        // name again does not reach the network. The server's inotify watcher
        // invalidates it when the name is created behind the client's back.
        CacheNegative,
        // mkdir and mknod: an error.
        Error,
    };

    explicit ResponseLookupInJob(NotFound notFound);

    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;

private:
    NotFound _notFound;
};
} // namespace FastTransport::TaskQueue
