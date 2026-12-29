#pragma once

#include <cstdint>
#include <string>

#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// Someone else made, removed or replaced a name: tells the client what is there now.
class SendNotifyInvalEntryJob : public ResponseFuseNetworkJob {
public:
    SendNotifyInvalEntryJob(std::uint64_t parentServerInode, std::string name);
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;

private:
    std::uint64_t _parentServerInode;
    std::string _name;
};

} // namespace FastTransport::TaskQueue
