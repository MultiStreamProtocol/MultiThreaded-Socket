#include "MessageTypeReadJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <cstring>
#include <memory>
#include <stop_token>
#include <string>
#include <utility>

#include "IConnection.hpp"
#include "IStatistics.hpp"
#include "ITaskScheduler.hpp"
#include "Logger.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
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
    // Nobody can tell where the next message begins: nothing more is read.
    const auto refuse = [&](const std::string& reason, Message&& packets) {
        LOGGER() << "[MessageTypeReadJob] " << "the connection is closed, the other side sent a wrong message: " << reason;
        connection.AddFreeRecvPackets(std::move(packets));
        connection.AddFreeRecvPackets(std::move(_messages));
        connection.Close();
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
        if (messages.empty() && connection.IsClosed()) {
            // Recv does not wait any more.
            return;
        }
        _messages.splice(std::move(messages));
    }

    if (_messages.front()->GetPayload().size() < Protocol::MessageWriter::HeaderSize) {
        refuse("its first packet is too short", {});
        return;
    }
    std::uint32_t messageSize = 0;
    std::memcpy(&messageSize, _messages.front()->GetPayload().data(), sizeof(messageSize));
    if (messageSize == 0 || messageSize > MaxMessagePackets) {
        refuse("number of packets: " + std::to_string(messageSize), {});
        return;
    }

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
        if (messages.empty() && connection.IsClosed()) {
            connection.AddFreeRecvPackets(std::move(_messages));
            return;
        }
        _messages.splice(std::move(messages));
        scheduler.Schedule(CreateNext(std::move(_messages)));
        return;
    }

    auto message = _messages.TryGenerate(messageSize);
    Protocol::MessageReader reader(std::move(message));
    MessageType type {};
    reader >> type;
    if (reader.IsBad()) {
        refuse("it has no type", reader.GetPackets());
        return;
    }
    TRACER() << "MessageType: " << static_cast<int>(type);
    const bool known = DispatchSideSpecific(type, std::move(reader), scheduler);

    scheduler.Schedule(CreateNext(std::move(_messages)));

    if (!known) {
        // Its end is known, so the next message can be read.
        const std::uint64_t messageId = reader.GetId(); // NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved): only a known type takes it
        LOGGER() << "[MessageTypeReadJob] " << "a message of an unknown type is skipped: " << static_cast<int>(type) << " id: " << messageId;
        connection.AddFreeRecvPackets(reader.GetPackets());
        OnUnknownMessage(messageId, scheduler);
    }
}

} // namespace FastTransport::TaskQueue
