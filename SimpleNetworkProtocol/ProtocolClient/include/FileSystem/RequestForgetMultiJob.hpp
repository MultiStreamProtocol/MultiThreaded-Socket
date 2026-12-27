#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <span>
#include <vector>

#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// The kernel forgets files. The client keeps them until they are not used for
// the lifetime (DropUnusedMetadataJob), and tells the server then. Only what has
// left the tree, e.g. a deleted file, is forgotten on the server right away.
class RequestForgetMultiJob : public FuseNetworkJob {
public:
    RequestForgetMultiJob(fuse_req_t request, std::span<fuse_forget_data> forgets);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override;

    // Tells the server what the client does not hold any more
    // (FileTree::TakeServerForgets), `limit` Leaves at most. `forgets` go as
    // they are.
    static void WriteServerForgets(Writer& writer, FileSystem::FileTree* tree, std::vector<FileSystem::FileTree::ServerForget> forgets, std::size_t limit);
    // Packets for that many.
    static std::size_t PacketsFor(std::size_t forgets);

private:
    fuse_req_t _request;
    std::vector<fuse_forget_data> _forgets;
};
} // namespace FastTransport::TaskQueue
