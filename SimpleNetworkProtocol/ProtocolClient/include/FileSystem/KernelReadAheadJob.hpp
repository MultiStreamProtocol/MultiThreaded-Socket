#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/types.h>

#include "FuseNetworkJob.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Hands a part of a file to KernelReadAhead: only the main queue knows its path. Sends nothing.
class KernelReadAheadJob : public FuseNetworkJob {
public:
    KernelReadAheadJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t begin, off_t end);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    fuse_ino_t _inode;
    FileSystem::RemoteFileId _remoteFile;
    off_t _begin;
    off_t _end;
};

} // namespace FastTransport::TaskQueue
