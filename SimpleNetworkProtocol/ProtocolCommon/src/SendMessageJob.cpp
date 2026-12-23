#include "SendMessageJob.hpp"
#include <Tracy.hpp>

#include "IConnection.hpp"
#include "IStatistics.hpp"
#include "Logger.hpp"
#include "WriteNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[SendNetworkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

std::unique_ptr<WriteNetworkJob> SendMessageJob::Create(Message&& message)
{
    return std::make_unique<SendMessageJob>(std::move(message));
}

SendMessageJob::SendMessageJob(Message&& message)
    : _message(std::move(message))
{
    TRACER() << "Create";
}

void SendMessageJob::ExecuteWriteNetwork(std::stop_token /*stop*/, ITaskScheduler& /*scheduler*/, Protocol::IConnection& connection)
{
    ZoneScopedN("SendMessageJob::ExecuteWriteNetwork");
    TRACER() << "Execute";

    TRACER() << "Send Lost: " << connection.GetStatistics().GetLostPackets()
             << " Duplicate: " << connection.GetStatistics().GetDuplicatePackets();
    connection.Send(std::move(_message));
}
} // namespace FastTransport::TaskQueue
