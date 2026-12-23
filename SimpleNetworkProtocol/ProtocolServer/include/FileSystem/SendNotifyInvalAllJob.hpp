#pragma once

#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// Tells the client that change notifications were lost (NotifyInvalAll).
class SendNotifyInvalAllJob : public ResponseFuseNetworkJob {
public:
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
};

} // namespace FastTransport::TaskQueue
