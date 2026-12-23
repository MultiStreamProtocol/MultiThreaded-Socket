#include "FastTransportProtocol.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <unordered_map>
#include <utility>

#include "Connection.hpp"
#include "ConnectionKey.hpp"
#include "ConnectionState.hpp"
#include "HeaderTypes.hpp"
#include "IConnection.hpp"
#include "IConnectionState.hpp"
#include "IPacket.hpp"
#include "Logger.hpp"
#include "OutgoingPacket.hpp"
#include "ThreadName.hpp"
#include "UDPQueue.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {
class ConnectionAddr;
} // namespace FastTransport::Protocol

#define TRACER() TRACE_LOGGER() << "[" << connection->GetConnectionKey() << "]: " // NOLINT(cppcoreguidelines-macro-usage, hicpp-no-array-decay)

namespace FastTransport::Protocol {

FastTransportContext::FastTransportContext(const ConnectionAddr& address)
    : _freeRecvPackets(UDPQueue::CreateBuffers(static_cast<std::size_t>(ThreadCount) * RecvPacketsPerThread))
    , _servicePackets(std::make_shared<IPacket::List>(UDPQueue::CreateBuffers(ServicePackets)))
    , _udpQueue(address, ThreadCount, 10000, RecvPacketsPerThread)
    , _sendContextThread(SendThread, std::ref(*this))
    , _recvContextThread(RecvThread, std::ref(*this))
{
    _udpQueue.Subscribe(*this);
    _udpQueue.Init();
}

IConnection::Ptr FastTransportContext::Accept(std::stop_token stop)
{
    Connection::Ptr connection = nullptr;
    {
        if (_incomingConnections.Wait(stop)) {

            connection = _incomingConnections.LockedGetBack();
            connection->SetConnected(true);
        } else {
            return connection;
        }
    }

    {
        const std::scoped_lock lock(_connectionsMutex);
        _connections.insert({ connection->GetConnectionKey(), connection });
    }

    return connection;
}

IConnection::Ptr FastTransportContext::Connect(const ConnectionAddr& dstAddr)
{
    const Connection::Ptr& connection = std::make_shared<Connection>(ConnectionState::SendingSynState, dstAddr, GenerateID(), *this);
    connection->SetServicePackets(_servicePackets);

    {
        const std::scoped_lock lock(_connectionsMutex);
        _connections.insert({ connection->GetConnectionKey(), connection });
    }

    return connection;
}

IPacket::List FastTransportContext::OnReceive(IPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    ZoneScopedN("FastTransport::OnReceive(batch)");
    IPacket::List freePackets;

    for (auto&& packet : packets) {
        auto packets = OnReceive(std::move(packet));
        freePackets.splice(std::move(packets));
    }

    return freePackets;
}

IPacket::List FastTransportContext::OnReceive(IPacket::Ptr&& packet)
{
    ZoneScopedN("FastTransport::OnReceive(single)");
    IPacket::List freePackets;

    if (!packet->IsValid()) {
        throw std::runtime_error("Not implemented");
    }

    Connection::Ptr foundConnection;

    {
        std::shared_lock sharedLock(_connectionsMutex);
        const auto connectionIt = _connections.find(ConnectionKey(packet->GetDstAddr(), packet->GetDstConnectionID()));

        if (connectionIt != _connections.end()) {
            foundConnection = connectionIt->second;
        } else {
            auto [connection, freeRecvPackets] = ListenState::Listen(std::move(packet), GenerateID(), *this);
            if (connection != nullptr) {
                connection->SetServicePackets(_servicePackets);

                {
                    sharedLock.unlock();
                    const std::scoped_lock lock(_connectionsMutex);
                    _connections.insert({ connection->GetConnectionKey(), connection });
                }

                {
                    _incomingConnections.LockedPushBack(std::move(connection));
                    _incomingConnections.NotifyAll();
                }
            }

            freePackets.splice(std::move(freeRecvPackets));
            return freePackets;
        }
    }

    freePackets.splice(foundConnection->OnRecvPackets(std::move(packet)));

    return freePackets;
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
    {
        std::unique_lock<Mutex> lock(_mutex);
        _condition.wait_for(lock, stop, 10ms, [this]() { return static_cast<bool>(_readySend); });
        _readySend = false;
    }

    OutgoingPacket::List packets;

    {
        const std::shared_lock lock(_connectionsMutex);

        for (auto& [key, connection] : _connections) {
            packets.splice(connection->GetPacketsToSend());
        }
    }

    if (!packets.empty()) {
        const std::scoped_lock lock(_mutex);
        _readySend = true;
    }

    OutgoingPacket::List inFlightPackets = Send(stop, packets);

    std::unordered_map<ConnectionKey, OutgoingPacket::List, ConnectionKey::HashFunction> connectionOutgoingPackets;
    for (auto& outgoingPacket : inFlightPackets) {
        auto& packet = outgoingPacket.GetPacket();
        const ConnectionKey key(packet->GetDstAddr(), packet->GetSrcConnectionID());

        connectionOutgoingPackets[key].push_back(std::move(outgoingPacket));
    }

    for (auto& [connectionKey, outgoingPackets] : connectionOutgoingPackets) {
        const std::shared_lock lock(_connectionsMutex);
        auto connection = _connections.find(connectionKey);

        if (connection != _connections.end()) {
            connection->second->ProcessSentPackets(std::move(outgoingPackets));
        } else {
            for (OutgoingPacket& packet : outgoingPackets) {
                auto& freePackets = packet.NeedAck() ? _freeSendPackets : *_servicePackets;
                freePackets.push_back(std::move(packet.GetPacket()));
            }
        }
    }
}

void FastTransportContext::RecvQueueStep(std::stop_token stop)
{
    ZoneScopedN("RecvQueueStep");
    // TODO: get 1k freePackets
    IPacket::List freePackets;
    freePackets.swap(_freeRecvPackets);

    auto receivedPackets = _udpQueue.Recv(stop, std::move(freePackets));

    auto freeRecvPackets = OnReceive(std::move(receivedPackets));

    freeRecvPackets.splice(GetConnectionsFreeRecvPackets());

    _freeRecvPackets.splice(std::move(freeRecvPackets));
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

    while (!stop.stop_requested()) {
        context.RemoveRecvClosedConnections();
        context.RecvQueueStep(stop);
        context.CheckRecvQueue();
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
    {
        const std::scoped_lock lock(_mutex);
        _readySend = true;
    }
    _condition.notify_all();
}

void FastTransportContext::OnOutgoingPackets()
{
    {
        const std::scoped_lock lock(_mutex);
        _readySend = true;
    }
    _condition.notify_all();
}

ConnectionID FastTransportContext::GenerateID()
{
    static std::atomic<ConnectionID> _nextID = 0;
    // TODO: Check after overflow
    return ++_nextID;
}

} // namespace FastTransport::Protocol
