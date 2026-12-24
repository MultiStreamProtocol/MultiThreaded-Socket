#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>

#include "FuseNetworkJob.hpp"
#include "Leaf.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

class RequestReadFileJob : public FuseNetworkJob {
public:
    // `leaf` is that of `inode`: the kernel may have forgotten the file by the
    // time a block fetched ahead is asked for.
    RequestReadFileJob(fuse_req_t request, std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t inode, size_t size, off_t offset, off_t skipped, FileSystem::RemoteFileId remoteFile);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    fuse_req_t _request;
    std::shared_ptr<FileSystem::Leaf> _leaf;
    fuse_ino_t _inode;
    size_t _size;
    off_t _offset;
    off_t _skipped;
    FileSystem::RemoteFileId _remoteFile;
};
} // namespace FastTransport::TaskQueue
