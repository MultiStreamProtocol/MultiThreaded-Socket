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

std::unique_ptr<WriteNetworkJob> SendMessageJob::CreateUrgent(Message&& message, std::uint32_t session)
{
    auto job = std::make_unique<SendMessageJob>(std::move(message), session);
    job->_urgent = true;
    return job;
}

SendMessageJob::SendMessageJob(Message&& message)
    : _message(std::move(message))
{
    TRACER() << "Create";
}

SendMessageJob::SendMessageJob(Message&& message, std::uint32_t session)
    : _message(std::move(message))
    , _session(session)
{
}

void SendMessageJob::ExecuteWriteNetwork(std::stop_token /*stop*/, ITaskScheduler& /*scheduler*/, Protocol::IConnection& connection)
{
    ZoneScopedN("SendMessageJob::ExecuteWriteNetwork");
    TRACER() << "Execute";

    TRACER() << "Send Lost: " << connection.GetStatistics().GetLostPackets()
             << " Duplicate: " << connection.GetStatistics().GetDuplicatePackets();
    const std::uint32_t session = _session.value_or(connection.GetSession());
    if (_urgent) {
        connection.SendUrgent(session, std::move(_message));
    } else {
        connection.SendInSession(session, std::move(_message));
    }
}
} // namespace FastTransport::TaskQueue
