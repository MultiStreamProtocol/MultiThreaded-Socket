#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <sys/types.h>

#include "FuseNetworkJob.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {

// copy_file_range(2): the server copies between two files it holds open, so the
// data does not travel. It does so after all the client sent before, and what is
// asked of either file later comes after it. The application waits for the answer.
class RequestCopyRangeJob : public FuseNetworkJob {
public:
    struct Place {
        fuse_ino_t inode;
        FileSystem::RemoteFileId file;
        off_t offset;
    } __attribute__((aligned(32)));

    // The changes that follow wait for the copy, so a long one is made in parts:
    // the application asks for the rest.
    static constexpr std::size_t MaxLength = 64UL * 1024 * 1024;

    RequestCopyRangeJob(FileSystem::WaitingRequest request, const Place& from, const Place& destination, std::size_t length);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    void OnFailed() override;

private:
    FileSystem::WaitingRequest _request;
    // 0: not made yet.
    std::uint64_t _copyId = 0;
    Place _from;
    Place _to;
    std::size_t _length;
};

} // namespace FastTransport::TaskQueue
