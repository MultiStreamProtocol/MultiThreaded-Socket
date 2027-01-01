#include "IConnectionState.hpp"

#include <chrono>
#include <memory>
#include <span>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

#include "Connection.hpp"
#include "ConnectionEvents.hpp"
#include "ConnectionKey.hpp"
#include "ConnectionState.hpp"
#include "HeaderTypes.hpp"
#include <Tracy.hpp>
#include <array>
#include <cstddef>

#include "IConnectionInternal.hpp"
#include "IPacket.hpp"
#include "IRecvQueue.hpp"
#include "IncomingSyns.hpp"
#include "KeyRing.hpp"
#include "Logger.hpp"
#include "OutgoingPacket.hpp"
#include "PacketNumber.hpp"

#define TRACER() TRACE_LOGGER() << "[" << connection.GetConnectionKey() << "-" << connection.GetDestinationID() << "]: " // NOLINT(cppcoreguidelines-macro-usage)

using namespace std::literals::chrono_literals;

namespace FastTransport::Protocol {

Connection::Ptr ListenState::Listen(const IncomingSyn& syn, ConnectionID myID, ConnectionEvents& subscriber, std::shared_ptr<const KeyRing> keys, std::size_t receiveSlots)
{
    const auto connection = std::make_shared<Connection>(ConnectionState::SendingSynAckState, syn.address, myID, subscriber, FirstPacketNumber, receiveSlots);
    connection->SetDestinationID(syn.peer);
    connection->SetPeerInstance(syn.instance);
    return connection->AnswerHello(std::move(keys), syn.hello) ? connection : nullptr;
}

namespace {
    // The connection has no use for the packet in this state. Not logged: anyone
    // can send such packets, as many as they like.
    std::tuple<ConnectionState, IPacket::List> Drop(IPacket::Ptr&& packet, ConnectionState state, IConnectionInternal& connection)
    {
        connection.CountDroppedPacket();
        IPacket::List freePackets;
        freePackets.push_back(std::move(packet));
        return { state, std::move(freePackets) };
    }
} // namespace

ConnectionState BasicConnectionState::SendPackets(IConnectionInternal& /*connection*/)
{
    throw std::runtime_error("Not implemented");
}

ConnectionState BasicConnectionState::OnTimeOut(IConnectionInternal& /*connection*/)
{
    throw std::runtime_error("Not implemented");
}

std::chrono::milliseconds BasicConnectionState::GetTimeout() const
{
    return 30s;
}

void BasicConnectionState::ProcessInflightPackets(IConnectionInternal& connection)
{
    IPacket::List freePackets = connection.ProcessAcks();
    connection.AddFreeUserSendPackets(std::move(freePackets));
}

std::tuple<ConnectionState, IPacket::List> SendingSynState::OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection)
{
    // Late: from the session before Restart, or from before the SYN is repeated.
    // The next SYN gets an answer of its own.
    return Drop(std::move(packet), ConnectionState::SendingSynState, connection);
}

ConnectionState SendingSynState::SendPackets(IConnectionInternal& connection)
{
    TRACER() << "SendingSynState::SendPackets";

    IPacket::Ptr synPacket = connection.GetFreeSendPacket();
    if (!synPacket) {
        return ConnectionState::SendingSynState;
    }

    synPacket->SetPacketType(PacketType::Syn);
    synPacket->SetSeqNumber(connection.GetInstance());
    synPacket->SetSrcConnectionID(connection.GetConnectionKey().GetID());
    // The packet was used before, e.g. for a reset: with that ID the other side
    // would take the SYN for a packet of the connection it lost.
    synPacket->SetDstConnectionID(0);
    synPacket->SetAddr(connection.GetConnectionKey().GetDestinaionAddr());
    synPacket->SetPayload(connection.GetHandshakeMessage());

    IPacket::List packets;
    packets.push_back(std::move(synPacket));
    connection.SendServicePackets(std::move(packets));

    return ConnectionState::WaitingSynAckState;
}

std::tuple<ConnectionState, IPacket::List> SendingSynAckState::OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection)
{
    if (packet->GetPacketType() != PacketType::Syn) {
        return Drop(std::move(packet), ConnectionState::SendingSynAckState, connection);
    }

    // SYN again. The answer to the first one is about to go.
    IPacket::List freePackets;
    freePackets.push_back(std::move(packet));
    return { ConnectionState::SendingSynAckState, std::move(freePackets) };
}

ConnectionState SendingSynAckState::SendPackets(IConnectionInternal& connection)
{
    TRACER() << "SendingSynAckState::SendPackets";

    IPacket::Ptr synPacket = connection.GetFreeSendPacket();
    if (!synPacket) {
        return ConnectionState::SendingSynAckState;
    }

    synPacket->SetPacketType(PacketType::SynAck);
    synPacket->SetDstConnectionID(connection.GetDestinationID());
    synPacket->SetSrcConnectionID(connection.GetConnectionKey().GetID());
    synPacket->SetAddr(connection.GetConnectionKey().GetDestinaionAddr());
    synPacket->SetPayload(connection.GetHandshakeMessage());

    IPacket::List packets;
    packets.push_back(std::move(synPacket));
    connection.SendServicePackets(std::move(packets));

    return ConnectionState::DataState;
}

std::tuple<ConnectionState, IPacket::List> WaitingSynAckState::OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection)
{
    TRACER() << "WaitingSynAckState::OnRecvPackets";

    std::tuple<ConnectionState, IPacket::List> result;
    auto& [connectionState, freePackets] = result;

    if (!packet->IsValid()) {
        connection.Close();
        freePackets.push_back(std::move(packet));
        connectionState = ConnectionState::WaitingSynAckState;
        return result;
    }

    if (connection.HasKeys() && packet->GetPacketType() != PacketType::SynAck) {
        // What the other side sends means nothing without the secret. The next SYN gets
        // another SYN-ACK.
        return Drop(std::move(packet), ConnectionState::WaitingSynAckState, connection);
    }

    switch (packet->GetPacketType()) {
    // The SYN-ACK got lost, but the other side is connected (a keep-alive).
    case PacketType::Sack:
    case PacketType::SynAck: {
        if (!connection.FinishHandshake(packet->GetSrcConnectionID(), packet->GetPayload())) {
            return Drop(std::move(packet), ConnectionState::WaitingSynAckState, connection);
        }
        connection.SetDestinationID(packet->GetSrcConnectionID());
        connection.SetConnected(true);
        freePackets.push_back(std::move(packet));
        break;
    }
    case PacketType::Data: {
        connection.SetDestinationID(packet->GetSrcConnectionID());
        connection.SetConnected(true);
        auto freeRecvPacket = connection.RecvPacket(std::move(packet));
        if (freeRecvPacket) {
            freePackets.push_back(std::move(freeRecvPacket));
        }
        break;
    }
    default: {
        LOGGER() << "WaitingSynAckState: unexpected packet type " << static_cast<int>(packet->GetPacketType());
        return Drop(std::move(packet), ConnectionState::WaitingSynAckState, connection);
    }
    }

    connectionState = ConnectionState::DataState;
    return result;
}

ConnectionState WaitingSynAckState::SendPackets(IConnectionInternal& /*connection*/)
{
    return ConnectionState::WaitingSynAckState;
}

ConnectionState WaitingSynAckState::OnTimeOut(IConnectionInternal& connection)
{
    LOGGER() << "[" << connection.GetConnectionKey() << "-" << connection.GetDestinationID() << "]: " << "WaitingSynAckState::OnTimeOut";

    return ConnectionState::SendingSynState;
}

std::chrono::milliseconds WaitingSynAckState::GetTimeout() const
{
    return 1s;
}

ConnectionState DataState::SendPackets(IConnectionInternal& connection)
{
    ZoneScopedN("DataState::SendPackets");
    const std::span<const PacketNumber> acks = connection.GetRecvQueue().TakeSelectiveAcks();
    const auto lastAck = connection.GetRecvQueue().GetLastAck();
    // TODO: maybe error after std::move second loop
    size_t acksOffset = 0;
    // A keep-alive is a window update that says nothing new.
    bool windowUpdate = connection.GetRecvQueue().NeedsWindowUpdate() || connection.NeedsKeepAlive();
    while (acksOffset < acks.size() || windowUpdate) {
        IPacket::Ptr packet = connection.GetFreeSendPacket();
        if (!packet) {
            break;
        }

        windowUpdate = false;
        packet->SetPacketType(PacketType::Sack);
        packet->SetSeqNumber(ToWire(connection.GetRecvQueue().AnnounceWindow()));
        packet->SetSrcConnectionID(connection.GetConnectionKey().GetID());
        packet->SetDstConnectionID(connection.GetDestinationID());
        packet->SetAckNumber(ToWire(connection.GetRecvQueue().GetLastAck()));
        packet->SetAddr(connection.GetConnectionKey().GetDestinaionAddr());

        std::array<SeqNumberType, MaxAcksSize> packetAcks; // NOLINT(cppcoreguidelines-pro-type-member-init, hicpp-member-init): only what is set is read
        std::size_t packetAcksSize = 0;

        while (acksOffset < acks.size() && packetAcksSize < packetAcks.size()) {
            if (acks[acksOffset] >= lastAck) {
                packetAcks.at(packetAcksSize++) = ToWire(acks[acksOffset]);
            }
            acksOffset++;
        }

        packet->SetAcks(std::span(packetAcks).first(packetAcksSize));

        IPacket::List packets;
        packets.push_back(std::move(packet));
        connection.SendServicePackets(std::move(packets));
    }

    if (auto repeated = connection.CheckTimeouts(); !repeated.lost.empty() || !repeated.copies.empty()) {
        connection.ReSendPackets(std::move(repeated));
    }

    auto [messages, urgent] = connection.GetSendUserData();
    for (auto& message : messages) {
        connection.SendDataPackets(std::move(message.packets));
    }
    for (auto& [message, needed] : urgent) {
        connection.SendUrgentDataPackets(std::move(message.packets), needed);
    }

    return ConnectionState::DataState;
}

std::tuple<ConnectionState, IPacket::List> DataState::OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection)
{
    ZoneScopedN("DataState::OnRecvPackets");
    std::tuple<ConnectionState, IPacket::List> result;
    auto& [connectionState, freePackets] = result;

    if (packet->GetPacketType() != PacketType::Syn && packet->GetSrcConnectionID() != connection.GetDestinationID()) {
        // Late, of an earlier session.
        return Drop(std::move(packet), ConnectionState::DataState, connection);
    }

    switch (packet->GetPacketType()) {
    case PacketType::SynAck: {
        freePackets.push_back(std::move(packet));
        break;
    }
    case PacketType::Sack: {
        connection.SetLastAck(packet->GetAckNumber());
        connection.SetSendWindowEnd(packet->GetSeqNumber());
        connection.AddAcks(packet->GetAcks());
        // send free;
        freePackets.push_back(std::move(packet));

        break;
    }
    case PacketType::Data: {
        // Its acknowledgement number is none, only that of a Sack is: taken for one, it
        // would free packets that have not arrived (IPacket::GetMessagePlace).
        auto freePacket = connection.RecvPacket(std::move(packet));
        if (freePacket) {
            freePackets.push_back(std::move(freePacket));
        }
        break;
    }
    case PacketType::Syn: {
        // Repeated: the SYN-ACK got lost.
        freePackets.push_back(std::move(packet));
        connectionState = ConnectionState::SendingSynAckState;
        return result;
    }
    default: {
        LOGGER() << "DataState: unexpected packet type " << static_cast<int>(packet->GetPacketType());
        return Drop(std::move(packet), ConnectionState::DataState, connection);
    }
    }
    connectionState = ConnectionState::DataState;
    return result;
}

ConnectionState DataState::OnTimeOut(IConnectionInternal& /*connection*/)
{
    return ConnectionState::DataState;
}

std::chrono::milliseconds DataState::GetTimeout() const
{
    // Silence does not end the connection: the data waits until the other side
    // can be reached again, however long that takes. The application may decide
    // otherwise (IConnection::GetSilence, Close).
    return std::chrono::hours(24 * 365 * 100);
}

std::tuple<ConnectionState, IPacket::List> ClosingState::OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection)
{
    return Drop(std::move(packet), ConnectionState::ClosingState, connection);
}

std::tuple<ConnectionState, IPacket::List> ClosedState::OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection)
{
    return Drop(std::move(packet), ConnectionState::ClosedState, connection);
}

} // namespace FastTransport::Protocol
