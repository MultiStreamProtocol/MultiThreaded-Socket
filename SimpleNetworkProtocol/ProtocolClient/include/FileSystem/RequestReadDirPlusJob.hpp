#pragma once

#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <vector>

#include "FuseNetworkJob.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// A page of a listing. The client answers it if it knows all names in the directory.
class RequestReadDirPlusJob : public FuseNetworkJob {
public:
    RequestReadDirPlusJob(FileSystem::WaitingRequest request, fuse_ino_t inode, size_t size, off_t off, FileHandle* handle);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    // The names, taken when a listing begins; nullptr if the server answers this page.
    const std::vector<std::string>* TakeNames(FileSystem::Leaf& directory);
    // `whole`: no others are to come. Returns false, without a reply, if there is nothing to say yet.
    bool ReplyLocally(FileSystem::Leaf& directory, const std::vector<std::string>& names, bool whole);

    FileSystem::WaitingRequest _request;
    fuse_ino_t _inode;
    size_t _size;
    off_t _off;
    // nullptr: a listing without one, by the server.
    FileHandle* _handle;
};
} // namespace FastTransport::TaskQueue
