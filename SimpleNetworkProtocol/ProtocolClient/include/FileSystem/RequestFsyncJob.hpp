#pragma once

#include <cstdint>
#include <functional>
#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "PendingSyncs.hpp"

namespace FastTransport::TaskQueue {

// fsync(2): the server gets it after every write sent before, and answers when
// the file, or the entries of the directory, are on its disk.
class RequestFsyncJob : public FuseNetworkJob {
public:
    // `syncId`: the request in `pending`, which must outlive the job.
    RequestFsyncJob(const FileSystem::PendingSyncs& pending, std::uint64_t syncId, fuse_ino_t inode, FileHandle* handle, bool dataOnly);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    std::reference_wrapper<const FileSystem::PendingSyncs> _pending;
    std::uint64_t _syncId;
    fuse_ino_t _inode;
    FileHandle* _handle;
    bool _dataOnly;
};

} // namespace FastTransport::TaskQueue
