#pragma once

#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// The client begins a session (RequestHello) and hears which of its requests
// this server's last run has done, whose files the server makes, and which run
// of the operating system it is (NotifySession).
class ResponseHelloJob : public ResponseFuseNetworkJob {
public:
    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
};

} // namespace FastTransport::TaskQueue
