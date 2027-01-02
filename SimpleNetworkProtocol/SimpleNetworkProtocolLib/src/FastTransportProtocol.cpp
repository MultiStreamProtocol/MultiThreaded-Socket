#include "FastTransportProtocol.hpp"
#include "SpeedController.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <unordered_map>
#include <utility>

#include "Connection.hpp"
#include "ConnectionKey.hpp"
#include "ConnectionState.hpp"
#include "Handshake.hpp"
#include "HeaderTypes.hpp"
#include "IConnection.hpp"
#include "IConnectionState.hpp"
#include "IPacket.hpp"
#include "IncomingSyns.hpp"
#include "KeyRing.hpp"
#include "Logger.hpp"
#include "OutgoingPacket.hpp"
#include "PacketNumber.hpp"
#include "PayloadSize.hpp"
#include "RecvQueue.hpp"
#include "ThreadName.hpp"
#include "UDPQueue.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {
class ConnectionAddr;
} // namespace FastTransport::Protocol

#define TRACER() TRACE_LOGGER() << "[" << connection->GetConnectionKey() << "]: " // NOLINT(cppcoreguidelines-macro-usage, hicpp-no-array-decay)

namespace FastTransport::Protocol {

int FastTransportContext::GetRecvPacketsPerThread(std::size_t payloadSize)
{
    return std::max(LeastRecvPacketsPerThread, static_cast<int>(ScalePackets(RecvPacketsPerThread, payloadSize)));
}

FastTransportContext::FastTransportContext(const ConnectionAddr& address, std::size_t payloadSize)
    : FastTransportContext(address, payloadSize, nullptr)
{
}

FastTransportContext::FastTransportContext(const ConnectionAddr& address, std::size_t payloadSize, std::shared_ptr<const KeyRing> keys)
    : FastTransportContext(address, payloadSize, std::move(keys), DefaultReceiveMemory)
{
}

FastTransportContext::FastTransportContext(const ConnectionAddr& address, std::size_t payloadSize, std::shared_ptr<const KeyRing> keys, std::uint64_t receiveMemory)
    : _freeRecvPackets(UDPQueue::CreateBuffers(static_cast<std::size_t>(ThreadCount) * static_cast<std::size_t>(GetRecvPacketsPerThread(payloadSize)), payloadSize))
    , _servicePackets(std::make_shared<IPacket::List>(UDPQueue::CreateBuffers(ServicePackets, payloadSize)))
    , _instance(std::random_device {}())
    , _keys(std::move(keys))
    , _receiveSlots(RecvQueue::CountSlots(receiveMemory, payloadSize))
    , _udpQueue(address, payloadSize, ThreadCount, SendPacketsPerThread, GetRecvPacketsPerThread(payloadSize))
    , _sendContextThread(SendThread, std::ref(*this))
    , _recvContextThread(RecvThread, std::ref(*this))
{
    _udpQueue.Subscribe(*this);
    _udpQueue.Init();
}

IConnection::Ptr FastTransportContext::Accept(std::stop_token stop)
{
    while (_incomingSyns.Wait(stop)) {
        Connection::Ptr connection;
        {
            const std::scoped_lock lock(_connectionsMutex);
            // Nothing if another Accept was faster, or the SYN has just expired.
            if (const auto syn = _incomingSyns.Take(IncomingSyns::clock::now())) {
                connection = ListenState::Listen(*syn, GenerateID(), *this, _keys, _receiveSlots);
                if (connection != nullptr) {
                    connection->SetServicePackets(_servicePackets);
                    connection->SetConnected(true);
                    _connections.insert({ connection->GetConnectionKey(), connection });
                }
            }
        }
        if (connection != nullptr) {
            OnSendPacket(); // the SYN-ACK
            return connection;
        }
    }

    return nullptr;
}

IConnection::Ptr FastTransportContext::Connect(const ConnectionAddr& dstAddr)
{
    const Connection::Ptr& connection = std::make_shared<Connection>(ConnectionState::SendingSynState, dstAddr, GenerateID(), *this, FirstPacketNumber, _receiveSlots);
    connection->SetServicePackets(_servicePackets);
    connection->SetInstance(_instance);
    connection->SetKeys(_keys);

    {
        const std::scoped_lock lock(_connectionsMutex);
        _connections.insert({ connection->GetConnectionKey(), connection });
    }

    return connection;
}

std::size_t FastTransportContext::GetConnectionCount() const
{
    const std::shared_lock lock(_connectionsMutex);
    return _connections.size() + _incomingSyns.GetCount();
}

IPacket::List FastTransportContext::OnReceive(IPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    ZoneScopedN("FastTransport::OnReceive(batch)");
    IPacket::List freePackets;

    while (!packets.empty()) {
        // Mostly many packets in a row are for one connection.
        const auto connection = FindReceiver(*packets.front());
        if (connection == nullptr) {
            auto single = packets.TryGenerate(1);
            freePackets.splice(OnReceive(std::move(single.front())));
            continue;
        }
        if (connection->IsLost()) {
            // The other side goes on with a session that has ended here (OnAbandoned), if the
            // first packet that said so got lost.
            RequestReset(*packets.front());
        }
        const ConnectionKey key = connection->GetConnectionKey();
        const auto end = std::ranges::find_if(packets, [&key](const IPacket::Ptr& packet) { return !IsFor(*packet, key); });
        IPacket::List samePackets;
        samePackets.splice(packets, packets.begin(), end);
        freePackets.splice(connection->OnRecvPackets(std::move(samePackets)));
    }

    return freePackets;
}

bool FastTransportContext::IsFor(const IPacket& packet, const ConnectionKey& key)
{
    return packet.IsValid() && packet.GetPacketType() != PacketType::Syn && packet.GetPacketType() != PacketType::Close
        && packet.GetDstConnectionID() == key.GetID() && packet.GetDstAddr() == key.GetDestinaionAddr();
}

Connection::Ptr FastTransportContext::FindReceiver(const IPacket& packet)
{
    if (!packet.IsValid()) {
        return nullptr;
    }
    const std::shared_lock lock(_connectionsMutex);
    const auto connection = _connections.find(ConnectionKey(packet.GetDstAddr(), packet.GetDstConnectionID()));
    return connection != _connections.end() && IsFor(packet, connection->first) ? connection->second : nullptr;
}

IPacket::List FastTransportContext::OnReceive(IPacket::Ptr&& packet)
{
    ZoneScopedN("FastTransport::OnReceive(single)");
    IPacket::List freePackets;

    if (!packet->IsValid()) {
        // Anyone can send a datagram here.
        TRACE_LOGGER() << "a packet that is not of this protocol, dropped";
        CountDropped(*packet);
        freePackets.push_back(std::move(packet));
        return freePackets;
    }

    Handshake::Message hello {};
    if (packet->GetPacketType() == PacketType::Syn) {
        const auto payload = packet->GetPayload();
        std::ranges::copy(payload.first(std::min(payload.size(), hello.size())), hello.begin());
        // First: it may end the session of the connection.
        if (!IsGenuineSyn(*packet, hello)) {
            CountDropped(*packet);
            freePackets.push_back(std::move(packet));
            return freePackets;
        }
    }

    Connection::Ptr foundConnection;

    {
        const std::shared_lock sharedLock(_connectionsMutex);
        const auto connectionIt = _connections.find(ConnectionKey(packet->GetDstAddr(), packet->GetDstConnectionID()));

        if (connectionIt != _connections.end()) {
            foundConnection = connectionIt->second;
        } else if (packet->GetPacketType() == PacketType::Syn) {
            // A repeated SYN belongs to the connection accepted for it, and one
            // of a program started anew to the connection it had before.
            const auto same = std::ranges::find_if(_connections, [&](const auto& pair) {
                return pair.first.GetDestinaionAddr() == packet->GetDstAddr() && pair.second->OnSyn(packet->GetSrcConnectionID(), packet->GetSeqNumber(), hello);
            });
            if (same != _connections.end()) {
                foundConnection = same->second;
            }
        }
        if (foundConnection == nullptr) {
            if (packet->GetPacketType() == PacketType::Syn) {
                // Anyone can send one: no connection before Accept.
                _incomingSyns.Add({ .address = packet->GetDstAddr(), .peer = packet->GetSrcConnectionID(), .instance = packet->GetSeqNumber(), .hello = hello }, IncomingSyns::clock::now());
            } else if (packet->GetPacketType() == PacketType::Data || packet->GetPacketType() == PacketType::Sack) {
                RequestReset(*packet);
            }
            freePackets.push_back(std::move(packet));
            return freePackets;
        }
    }

    if (packet->GetPacketType() == PacketType::Close) {
        foundConnection->OnReset(packet->GetSrcConnectionID());
        freePackets.push_back(std::move(packet));
        return freePackets;
    }

    freePackets.splice(foundConnection->OnRecvPackets(std::move(packet)));

    return freePackets;
}

bool FastTransportContext::IsGenuineSyn(const IPacket& packet, const Handshake::Message& hello)
{
    if (_keys == nullptr || Handshake::IsGenuine(*_keys, hello, { .connecting = packet.GetSrcConnectionID(), .instance = packet.GetSeqNumber() })) {
        return true;
    }
    // Anyone can send them, but a wrong key file is hard to find without it.
    if (const auto now = std::chrono::steady_clock::now(); now - _refusedLogged >= RefusedLogInterval) {
        _refusedLogged = now;
        LOGGER() << "[" << ConnectionKey(packet.GetDstAddr(), packet.GetSrcConnectionID()) << "]: refused, it does not have the key";
    }
    return false;
}

void FastTransportContext::CountDropped(const IPacket& packet)
{
    const std::shared_lock lock(_connectionsMutex);
    const auto found = std::ranges::find_if(_connections, [&packet](const auto& pair) {
        return pair.first.GetDestinaionAddr() == packet.GetDstAddr();
    });
    if (found != _connections.end()) {
        found->second->GetStatistics().AddDroppedPackets();
    }
}

void FastTransportContext::RequestReset(const IPacket& packet)
{
    RequestReset(packet.GetDstAddr(), packet.GetSrcConnectionID(), packet.GetDstConnectionID());
}

void FastTransportContext::RequestReset(const ConnectionAddr& address, ConnectionID peer, ConnectionID connection)
{
    const std::scoped_lock lock(_resetsMutex);
    if (_resets.size() < MaxResets) {
        _resets.push_back({ .address = address, .peer = peer, .connection = connection });
    }
}

void FastTransportContext::RunAsReceiver(const std::function<void()>& work)
{
    {
        const std::scoped_lock lock(_receiving);
        work();
    }
    // Packets that came meanwhile: their thread did not wait for the lock.
    OnIncomingPackets();
}

void FastTransportContext::OnAbandoned(const ConnectionKey& key, ConnectionID peer)
{
    RequestReset(key.GetDestinaionAddr(), peer, key.GetID());
    OnSendPacket();
}

ConnectionID FastTransportContext::OnNewSession(const ConnectionKey& key)
{
    const std::scoped_lock lock(_connectionsMutex);
    auto connection = _connections.extract(key);
    if (connection.empty()) {
        // It was closed meanwhile.
        return key.GetID();
    }
    const ConnectionID connectionId = GenerateID();
    connection.key() = ConnectionKey(key.GetDestinaionAddr(), connectionId);
    _connections.insert(std::move(connection));
    return connectionId;
}

OutgoingPacket::List FastTransportContext::MakeResets()
{
    std::vector<UnknownConnection> unknown;
    {
        const std::scoped_lock lock(_resetsMutex);
        unknown.swap(_resets);
    }
    OutgoingPacket::List packets;
    for (const auto& connection : unknown) {
        if (_servicePackets->empty()) {
            break;
        }
        IPacket::Ptr packet = std::move(_servicePackets->back());
        _servicePackets->pop_back();
        packet->SetMagic();
        packet->SetPacketType(PacketType::Close);
        packet->SetSrcConnectionID(connection.connection);
        packet->SetDstConnectionID(connection.peer);
        packet->SetAddr(connection.address);
        packet->SetPayload(std::span<IPacket::ElementType>());
        packets.push_back(OutgoingPacket(std::move(packet), false));
    }
    return packets;
}

void FastTransportContext::ConnectionsRun(std::stop_token stop)
{
    ZoneScopedN("ConnectionsRun");
    {
        const std::shared_lock lock(_connectionsMutex);

        for (auto& [key, connection] : _connections) {
            connection->Run();
        }
    }

    SendQueueStep(stop);
}

void FastTransportContext::SendQueueStep(std::stop_token stop)
{
    ZoneScopedN("SendQueueStep");
    // Also without a reason: packets may be late.
    (void)_sendSignal.Wait(stop, _waitsForTime ? SpeedController::PaceInterval : 10ms);

    OutgoingPacket::List packets = MakeResets();

    _waitsForTime = false;
    {
        const std::shared_lock lock(_connectionsMutex);

        for (auto& [key, connection] : _connections) {
            packets.splice(connection->GetPacketsToSend());
            _waitsForTime = _waitsForTime || connection->WaitsForTime();
        }
    }

    if (!packets.empty()) {
        _sendSignal.Notify();
    }

    OutgoingPacket::List sentPackets = Send(stop, packets);

    // Packets of one connection follow each other. Only the sender is looked at: the
    // packets themselves were last used by other threads.
    while (!sentPackets.empty()) {
        const std::uint32_t sender = sentPackets.front().GetSender();
        const auto end = std::ranges::find_if(sentPackets, [sender](const OutgoingPacket& packet) { return packet.GetSender() != sender; });
        OutgoingPacket::List samePackets;
        samePackets.splice(sentPackets, sentPackets.begin(), end);
        GiveBackSent(sender, std::move(samePackets));
    }
}

void FastTransportContext::GiveBackSent(std::uint32_t sender, OutgoingPacket::List&& packets)
{
    {
        const std::shared_lock lock(_connectionsMutex);
        const auto connection = std::ranges::find_if(_connections, [sender](const auto& pair) { return pair.second->GetNumber() == sender; });
        if (connection != _connections.end()) {
            connection->second->ProcessSentPackets(std::move(packets));
            return;
        }
    }
    // Resets, or the connection is gone.
    for (OutgoingPacket& packet : packets) {
        auto& freePackets = packet.NeedAck() ? _freeSendPackets : *_servicePackets;
        freePackets.push_back(std::move(packet.GetPacket()));
    }
}

void FastTransportContext::OnIncomingPackets()
{
    // The check comes after the lock is released: who failed to get it has added the
    // packets before.
    while (_udpQueue.HasReceived()) {
        const std::unique_lock lock(_receiving, std::try_to_lock);
        if (!lock) {
            // The one that has it takes them too.
            return;
        }
        Receive();
    }
}

void FastTransportContext::Receive()
{
    ZoneScopedN("Receive");
    _freeRecvPackets.splice(OnReceive(_udpQueue.TakeReceived()));
    _freeRecvPackets.splice(GetConnectionsFreeRecvPackets());

    IPacket::List freePackets;
    freePackets.swap(_freeRecvPackets);
    _udpQueue.AddFreeBuffers(std::move(freePackets));
}

void FastTransportContext::ReleaseUnused(std::chrono::steady_clock::time_point now)
{
    _udpQueue.ReleaseUnused(now);
    const std::shared_lock lock(_connectionsMutex);
    for (auto& [key, connection] : _connections) {
        connection->ReleaseUnused(now);
    }
}

void FastTransportContext::CheckRecvQueue()
{
    ZoneScopedN("CheckRecvQueue");
    const std::shared_lock lock(_connectionsMutex);

    for (auto& [key, connection] : _connections) {
        connection->ProcessRecvPackets();
    }
}

void FastTransportContext::RemoveRecvClosedConnections()
{
    ZoneScopedN("RemoveRecvClosedConnections");
    {
        const std::shared_lock sharedLock(_connectionsMutex);
        if (std::ranges::none_of(_connections, [](const auto& pair) { return pair.second->IsClosed(); })) {
            return;
        }
    }

    const std::scoped_lock lock(_connectionsMutex);
    std::erase_if(_connections, [this](const std::pair<ConnectionKey, Connection::Ptr>& that) {
        const auto& [key, connection] = that;

        if (connection->IsClosed()) {
            TRACER() << "RemoveRecvClosedConnections - Closed";
            IPacket::List freeRecvPackets = connection->CleanFreeRecvPackets();
            _freeRecvPackets.splice(std::move(freeRecvPackets));
        }

        return connection->CanBeDeleted();
    });
}

void FastTransportContext::RemoveSendClosedConnections()
{
    ZoneScopedN("RemoveSendClosedConnections");
    {
        const std::shared_lock sharedLock(_connectionsMutex);
        if (std::ranges::none_of(_connections, [](const auto& pair) { return pair.second->IsClosed(); })) {
            return;
        }
    }

    const std::scoped_lock lock(_connectionsMutex);
    std::erase_if(_connections, [this](const std::pair<ConnectionKey, Connection::Ptr>& that) {
        const auto& [key, connection] = that;

        if (connection->IsClosed()) {
            TRACER() << "RemoveSendClosedConnections - Closed";
            IPacket::List freeSendPackets = connection->CleanFreeSendPackets();
            _freeSendPackets.splice(std::move(freeSendPackets));
        }

        return connection->CanBeDeleted();
    });
}

OutgoingPacket::List FastTransportContext::Send(std::stop_token stop, OutgoingPacket::List& packets)
{
    return _udpQueue.Send(stop, std::move(packets));
}

void FastTransportContext::SendThread(std::stop_token stop, FastTransportContext& context)
{
    SetThreadName("SendThread");
    ZoneScopedN("SendThread");

    while (!stop.stop_requested()) {
        context.RemoveSendClosedConnections();
        context.ConnectionsRun(stop);
    }
}

void FastTransportContext::RecvThread(std::stop_token stop, FastTransportContext& context)
{
    SetThreadName("RecvThread");
    ZoneScopedN("RecvThread");

    std::mutex mutex;
    std::condition_variable_any never;
    while (!stop.stop_requested()) {
        {
            const std::scoped_lock lock(context._receiving);
            context.RemoveRecvClosedConnections();
            context.Receive();
            context.CheckRecvQueue();
        }
        // Packets that came meanwhile: their thread did not wait for the lock.
        context.OnIncomingPackets();
        context.ReleaseUnused(std::chrono::steady_clock::now());
#ifdef __linux__
        context._udpQueue.CheckDrops(std::chrono::steady_clock::now());
#endif

        std::unique_lock lock(mutex);
        never.wait_for(lock, stop, HousekeepingInterval, [] { return false; });
    }
}

IPacket::List FastTransportContext::GetConnectionsFreeRecvPackets()
{
    const std::shared_lock lock(_connectionsMutex);

    IPacket::List freeRecvPackets;
    for (auto& [key, connection] : _connections) {
        freeRecvPackets.splice(connection->GetFreeRecvPackets());
    }

    return freeRecvPackets;
}

void FastTransportContext::OnSendPacket()
{
    _sendSignal.Notify();
}

void FastTransportContext::OnSendAck()
{
    _sendSignal.NotifyAck();
}

void FastTransportContext::OnOutgoingPackets()
{
    _sendSignal.Notify();
}

ConnectionID FastTransportContext::GenerateID()
{
    // Not from 0: a restarted process must not take the IDs of its last run,
    // which the other side may still use.
    static std::atomic<ConnectionID> _nextID = static_cast<ConnectionID>(std::random_device {}());
    // An ID comes again after 2^32 connections; whether it is still in use is not checked.
    const ConnectionID connectionID = ++_nextID;
    // 0 is the destination of a SYN.
    return connectionID != 0 ? connectionID : ++_nextID;
}

} // namespace FastTransport::Protocol
