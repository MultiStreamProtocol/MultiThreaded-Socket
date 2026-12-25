#include "SendNotifyInvalAllJob.hpp"

#include <stop_token>

#include "MessageType.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message SendNotifyInvalAllJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& /*fileTree*/)
{
    writer << MessageType::NotifyInvalAll;
    return {};
}

} // namespace FastTransport::TaskQueue
