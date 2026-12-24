#pragma once

#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// This server was started anew, and the client tells it the files it knows
// (RequestReclaimLeaves), with their IDs. Directories come before what is in them.
class ResponseReclaimLeavesJob : public ResponseFuseNetworkJob {
public:
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
};

// The client does not know whether this rename was done (RequestReclaimRename).
// If it was, the file goes by its new name from now on.
class ResponseReclaimRenameJob : public ResponseFuseNetworkJob {
public:
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
};

// The same for the files it holds open (RequestReclaimFiles).
class ResponseReclaimFilesJob : public ResponseFuseNetworkJob {
public:
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
};

} // namespace FastTransport::TaskQueue
