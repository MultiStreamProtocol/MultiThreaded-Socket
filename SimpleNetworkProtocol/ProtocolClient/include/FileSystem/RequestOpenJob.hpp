#pragma once

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>

#include "FuseNetworkJob.hpp"
#include "RemoteFileHandle.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Replies without waiting for the server when the client knows the file
// (Leaf::CanOpenLocally): it chooses the handle's ID, and the server answers
// only if it could not open the file (ResponseOpenInJob).
class RequestOpenJob : public FuseNetworkJob {
public:
    RequestOpenJob(FileSystem::WaitingRequest request, fuse_ino_t inode, struct fuse_file_info* fileInfo);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    void WriteRequest(Writer& writer, std::uint64_t requestId, FileSystem::RemoteFileId remoteFile) const;
    // The files that will probably be opened next (FileReadAhead).
    void ReadAhead(FileSystem::Leaf& leaf);
    void ReplyLocally(FileSystem::Leaf& leaf, FileSystem::RemoteFileId remoteFile);

    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    fuse_file_info _fileInfo;
};
} // namespace FastTransport::TaskQueue
