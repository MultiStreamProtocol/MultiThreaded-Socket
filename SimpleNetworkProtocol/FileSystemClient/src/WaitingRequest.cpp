#include "WaitingRequest.hpp"

#include <cerrno>
#include <fuse3/fuse_lowlevel.h>

#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

namespace FastTransport::FileSystem {

void WaitingRequest::Fail() noexcept // NOLINT(bugprone-exception-escape)
{
    if (_request == nullptr) {
        return;
    }
    LOGGER() << "[WaitingRequest] " << "nobody replied to a request, it fails: " << _request;
    // The process may be gone by now.
    FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(Take()), EIO));
}

} // namespace FastTransport::FileSystem
