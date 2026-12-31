#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <optional>
#include <sys/stat.h>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Changes mode, owner, size and times (FUSE_SET_ATTR_* in `toSet`). The
// server replies with a ResponseGetAttr message. The client answers at once if
// it knows the attributes and the server will not refuse. The mtime and ctime the kernel's
// writeback cache sends for a regular file whose attributes the client knows
// are answered by the client:
// the times go to the server later (FlushTimesJob), or with the next setattr.
class RequestSetAttrJob : public FuseNetworkJob {
public:
    RequestSetAttrJob(FileSystem::WaitingRequest request, fuse_ino_t inode, const struct stat& attr, int toSet, FileSystem::RemoteFileId remoteFile, ITaskScheduler* scheduler);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    bool SetTimesLocally(FileSystem::Leaf& leaf);
    // Any change the client may make itself (LocalChanges::CanSetAttributes):
    // answers it. The request is still sent, with `_request` null.
    void SetLocally(FileSystem::Leaf& leaf);
    struct LocalReply {
        struct stat attr;
        // Truncated.
        std::shared_ptr<FileSystem::Leaf> leaf;
    } __attribute__((aligned(128)));
    // After SetLocally, once the request is logged.
    void ReplyLocally(const LocalReply& local);

    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    struct stat _attr;
    int _toSet;
    FileSystem::RemoteFileId _remoteFile;
    // Runs the truncate of the cached data; without it truncates wait.
    ITaskScheduler* _scheduler;
    std::optional<LocalReply> _localReply;
};
} // namespace FastTransport::TaskQueue
