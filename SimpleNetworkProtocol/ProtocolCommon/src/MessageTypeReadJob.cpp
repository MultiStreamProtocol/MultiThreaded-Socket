#include "MessageTypeReadJob.hpp"
#include <Tracy.hpp>

#include <cstddef>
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

bool MessageTypeReadJob::Dispatch(Message&& message, ITaskScheduler& scheduler, IConnection& connection)
{
    Protocol::MessageReader reader(std::move(message));
    MessageType type {};
    reader >> type;
    if (reader.IsBad()) {
        connection.AddFreeRecvPackets(reader.GetPackets());
        return false;
    }
    TRACER() << "MessageType: " << static_cast<int>(type);
    if (!DispatchSideSpecific(type, std::move(reader), scheduler)) {
        // Its end is known, so the next message can be read.
        const std::uint64_t messageId = reader.GetId(); // NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved): only a known type takes it
        LOGGER() << "[MessageTypeReadJob] " << "a message of an unknown type is skipped: " << static_cast<int>(type) << " id: " << messageId;
        connection.AddFreeRecvPackets(reader.GetPackets());
        OnUnknownMessage(messageId, scheduler);
    }
    return true;
}

bool MessageTypeReadJob::Accept(Message&& received, ITaskScheduler& scheduler, IConnection& connection) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    bool good = true;
    while (good && !received.empty() && received.front()->GetMessagePlace() != 0) {
        std::size_t count = 0;
        for (auto packet = received.begin(); packet != received.end() && (*packet)->GetMessagePlace() == count + 1; ++packet) {
            ++count;
        }
        good = count != 0 && Dispatch(received.TryGenerate(count), scheduler, connection);
    }
    _messages.splice(std::move(received));
    return good;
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
    constexpr auto NoType = "it has no type";
    // Nobody can tell where the next message begins: nothing more of this session is read.
    const auto refuse = [&](const std::string& reason) {
        LOGGER() << "[MessageTypeReadJob] " << "the session ends, the other side sent a wrong message: " << reason;
        connection.AddFreeRecvPackets(std::move(_messages));
        connection.Abandon();
        if (connection.IsLost()) {
            restart();
        }
    };

    while (_messages.empty()) {
        if (stop.stop_requested()) {
            return;
        }
        ZoneScopedN("MessageTypeReadJob::RecvFirst");
        const bool lost = connection.IsLost();
        auto received = connection.Recv(stop, IPacket::List());
        if (received.empty() && lost) {
            restart();
            return;
        }
        if (received.empty() && connection.IsClosed()) {
            // Recv does not wait any more.
            return;
        }
        if (!Accept(std::move(received), scheduler, connection)) {
            refuse(NoType);
            return;
        }
    }

    if (_messages.front()->GetPayload().size() < Protocol::MessageWriter::HeaderSize) {
        refuse("its first packet is too short");
        return;
    }
    std::uint32_t messageSize = 0;
    std::memcpy(&messageSize, _messages.front()->GetPayload().data(), sizeof(messageSize));
    if (messageSize == 0 || messageSize > MaxMessagePackets) {
        refuse("number of packets: " + std::to_string(messageSize));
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
        if (!Accept(std::move(messages), scheduler, connection)) {
            refuse(NoType);
            return;
        }
        scheduler.Schedule(CreateNext(std::move(_messages)));
        return;
    }

    if (!Dispatch(_messages.TryGenerate(messageSize), scheduler, connection)) {
        refuse(NoType);
        return;
    }
    scheduler.Schedule(CreateNext(std::move(_messages)));
}

} // namespace FastTransport::TaskQueue
