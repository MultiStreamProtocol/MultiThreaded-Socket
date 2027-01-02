#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// Releases the references the kernel forgets of the root; RequestForgetMultiJob does it
// for all others. A job, since the references belong to the main queue and the FUSE
// callback runs on another thread.
class ReleaseLeafRefJob : public ResponseInFuseNetworkJob {
public:
    ReleaseLeafRefJob(fuse_ino_t clientInode, std::uint64_t nlookup);

    Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override;

private:
    fuse_ino_t _clientInode;
    std::uint64_t _nlookup;
};

} // namespace FastTransport::TaskQueue
