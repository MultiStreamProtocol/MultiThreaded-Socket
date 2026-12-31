#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "MessageType.hpp"
#include "PayloadSize.hpp"
#include "PendingSyncs.hpp"

namespace FastTransport::TaskQueue {

// fsync(2): the server does it after all changes of the file sent before, and
// answers when the file, or the entries of the directory, are on its disk. If it
// can, it takes only those changes along and leaves what is about other files
// behind (HurryChanges).
class RequestFsyncJob : public FuseNetworkJob {
public:
    // `syncId`: the request in `pending`, which must outlive the job.
    RequestFsyncJob(FileSystem::PendingSyncs& pending, std::uint64_t syncId, fuse_ino_t inode, FileHandle* handle, bool dataOnly);
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override { return (MaxHurriedRequests * sizeof(std::uint64_t) / Protocol::DefaultPayloadSize) + 2; }
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    void OnFailed() override;

private:
    std::reference_wrapper<FileSystem::PendingSyncs> _pending;
    std::uint64_t _syncId;
    fuse_ino_t _inode;
    FileHandle* _handle;
    bool _dataOnly;
};

} // namespace FastTransport::TaskQueue
