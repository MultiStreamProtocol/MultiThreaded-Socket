#pragma once

#include <cerrno>
#include <sys/types.h>

#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

class FileTree;

class IPendingJob {
public:
    IPendingJob() = default;
    IPendingJob(const IPendingJob&) = delete;
    IPendingJob& operator=(const IPendingJob&) = delete;
    IPendingJob(IPendingJob&&) = delete;
    IPendingJob& operator=(IPendingJob&&) = delete;
    virtual ~IPendingJob() = default;
    virtual void Execute() = 0;
    // Called instead of Execute() when the awaited block may not stay in the
    // cache (BlockFetches::Finished::stale): the job must take its data from `tree`
    // before it returns.
    virtual void ExecuteNow(FileTree& /*tree*/) { Execute(); }
    // Called instead of Execute() when the scheduler is shutting down and the
    // awaited block will never arrive. Implementations should send an error reply
    // to any held FUSE request so the FUSE kernel can unblock the calling process.
    virtual void Cancel() { }
    // Called instead of Execute() when fetching the awaited block failed with
    // `error` (an errno value). Implementations should reply with it.
    virtual void Fail(int /*error*/) { Cancel(); }
    // Called instead of Execute() when the awaited block starts at or past the
    // end of the file on the server (`eofOffset`, the file shrank since its
    // size was learned): there is no data to wait for. Implementations should
    // answer with the data that lies before eofOffset, or with 0 bytes.
    virtual void Eof(off_t /*eofOffset*/) { Fail(EIO); }
    // The server handle the job reads with; Invalid if none.
    [[nodiscard]] virtual RemoteFileId GetRemoteFile() const { return RemoteFileId::Invalid; }
};

} // namespace FastTransport::FileSystem
