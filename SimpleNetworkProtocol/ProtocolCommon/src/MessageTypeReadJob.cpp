#include "MessageTypeReadJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>

#include "IConnection.hpp"
#include "IStatistics.hpp"
#include "ITaskScheduler.hpp"
#include "Logger.hpp"
#include "MergeIn.hpp"
#include "MergeOut.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "ReadNetworkJob.hpp"

#define TRACER() TRACE_LOGGER() << "[MessageTypeReadJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

MessageTypeReadJob::MessageTypeReadJob(FastTransport::FileSystem::FileTree& fileTree, Message&& messages)
    : _fileTree(fileTree)
    , _messages(std::move(messages))
{
    TRACER() << "Create";
}

void MessageTypeReadJob::ExecuteReadNetwork(std::stop_token stop, ITaskScheduler& scheduler, Protocol::IConnection& connection)
{
    ZoneScopedN("MessageTypeReadJob::ExecuteReadNetwork");
    TRACER() << "Execute";

    const auto restart = [&] {
        // The rest of a message will never come.
        connection.AddFreeRecvPackets(std::move(_messages));
        if (connection.Restart(stop)) {
            scheduler.OnConnectionRestarted();
            scheduler.Schedule(CreateNext({}));
        }
    };

    while (_messages.empty()) {
        if (stop.stop_requested()) {
            return;
        }
        if (connection.IsLost()) {
            auto received = connection.Recv(stop, IPacket::List());
            if (received.empty()) {
                restart();
                return;
            }
            _messages.splice(std::move(received));
            break;
        }
        ZoneScopedN("MessageTypeReadJob::RecvFirst");
        auto messages = connection.Recv(stop, IPacket::List());
        _messages.splice(std::move(messages));
    }

    std::uint32_t messageSize = 0;
    assert(_messages.front()->GetPayload().size() >= sizeof(messageSize));
    std::memcpy(&messageSize, _messages.front()->GetPayload().data(), sizeof(messageSize));

    TRACER() << "messageSize: " << messageSize << " messageSize: " << _messages.size();
    if (messageSize > _messages.size()) {
        ZoneScopedN("MessageTypeReadJob::RecvMore");
        auto messages = connection.Recv(stop, IPacket::List());
        TRACER() << "Recv Lost: " << connection.GetStatistics().GetLostPackets()
                 << " Duplicate: " << connection.GetStatistics().GetDuplicatePackets();
        if (stop.stop_requested()) {
            return;
        }
        if (messages.empty() && connection.IsLost()) {
            restart();
            return;
        }
        _messages.splice(std::move(messages));
        scheduler.Schedule(CreateNext(std::move(_messages)));
        return;
    }

    auto message = _messages.TryGenerate(messageSize);
    Protocol::MessageReader reader(std::move(message));
    const bool known = Dispatch(reader, scheduler);

    scheduler.Schedule(CreateNext(std::move(_messages)));

    if (!known) {
        connection.AddFreeRecvPackets(reader.GetPackets());
        OnUnknownMessage(reader.GetId(), scheduler);
    }
}

bool MessageTypeReadJob::Dispatch(Protocol::MessageReader& reader, ITaskScheduler& scheduler)
{
    const std::uint64_t messageId = reader.GetId();
    MessageType type {};
    reader >> type;
    TRACER() << "MessageType: " << static_cast<int>(type);
    switch (type) {
    case MessageType::RequestTree:
        scheduler.Schedule(MergeOut::Create(_fileTree));
        return true;
    case MessageType::ResponseTree:
        scheduler.Schedule(MergeIn::Create(_fileTree, std::move(reader)));
        return true;
    default:
        if (DispatchSideSpecific(type, std::move(reader), scheduler)) {
            return true;
        }
        LOGGER() << "[MessageTypeReadJob] " << "a message of an unknown type is skipped: " << static_cast<int>(type) << " id: " << messageId;
        return false;
    }
}

} // namespace FastTransport::TaskQueue
