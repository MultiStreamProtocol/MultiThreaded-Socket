#include "Connection.hpp"
#include <Tracy.hpp>

#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <utility>

#include "ConnectionEvents.hpp"
#include "ConnectionKey.hpp"
#include "ConnectionState.hpp"
#include "HeaderTypes.hpp"
#include "IConnectionState.hpp"
#include "IInFlightQueue.hpp"
#include "IPacket.hpp"
#include "IRecvQueue.hpp"
#include "ISendQueue.hpp"
#include "IStatistics.hpp"
#include "InFlightQueue.hpp"
#include "Logger.hpp"
#include "OutgoingPacket.hpp"
#include "RecvQueue.hpp"
#include "RecvQueueStatus.hpp"
#include "SendQueue.hpp"
#include "Statistics.hpp"

namespace FastTransport::Protocol {
class ConnectionAddr;
} // namespace FastTransport::Protocol

namespace FastTransport::Protocol {

Connection::Connection(ConnectionState state, const ConnectionAddr& addr, ConnectionID myID, ConnectionEvents& subscriber)
    : _context(std::make_shared<ConnectionContext>())
    , _key(addr, myID)
    , _lastPacketReceive(clock::now())
    , _lastPacketSend(clock::now())
    , _inFlightQueue(std::make_unique<InFlightQueue>(_context))
    , _recvQueue(std::make_unique<RecvQueue>())
    , _sendQueue(std::make_unique<SendQueue>())
    , _closed(false)
    , _cleanRecvBuffers(false)
    , _cleanSendBuffers(false)
    , _connectionState(state)
    , _eventSubscribers({ subscriber })
    , _connects(state == ConnectionState::SendingSynState)
{

    _states.emplace(ConnectionState::ClosedState, std::make_unique<ClosedState>());
    _states.emplace(ConnectionState::ClosingState, std::make_unique<ClosingState>());
    _states.emplace(ConnectionState::DataState, std::make_unique<DataState>());
    _states.emplace(ConnectionState::SendingSynAckState, std::make_unique<SendingSynAckState>());
    _states.emplace(ConnectionState::SendingSynState, std::make_unique<SendingSynState>());
    _states.emplace(ConnectionState::WaitingSynAckState, std::make_unique<WaitingSynAckState>());
    _states.emplace(ConnectionState::WaitingSynState, std::make_unique<WaitingSynState>());
}

Connection ::~Connection() = default;

IPacket::List Connection::OnRecvPackets(IPacket::Ptr&& packet)
{
    ZoneScopedN("Connection::OnRecvPackets");
    if (_lost) {
        IPacket::List refused;
        refused.push_back(std::move(packet));
        return refused;
    }
    _lastPacketReceive = clock::now();
    auto [connectionState, freePackets] = _states[_connectionState]->OnRecvPackets(std::move(packet), *this);

    _connectionState = connectionState;

    IPacket::List temp;
    _freeRecvPackets.LockedSwap(temp);
    freePackets.splice(std::move(temp));

    NotifySendPacketsEvent();
    return std::move(freePackets);
}

bool Connection::IsConnected() const
{
    return _connected;
}

void Connection::SetConnected(bool connected)
{
    _connected = connected;
}

const IStatistics& Connection::GetStatistics() const
{
    return _statistics;
}

Statistics& Connection::GetStatistics()
{
    return _statistics;
}

ConnectionContext& Connection::GetContext()
{
    return *_context;
}

IPacket::List Connection::GetFreeSendPackets(std::stop_token stop)
{
    IPacket::List result;
    {
        if (_freeUserSendPackets.Wait(stop, [this]() { return IsClosed(); })) {
            _freeUserSendPackets.LockedSwap(result);
        }
    }

    return result;
}

IPacket::List Connection::TryGetFreeSendPackets()
{
    IPacket::List result;
    _freeUserSendPackets.LockedSwap(result);
    for (auto& packet : result) {
        packet->SetPayloadSize(MaxPayloadSize);
    }
    return result;
}

void Connection::Send(IPacket::List&& data)
{
    ZoneScopedN("Connection::Send");
    AddUserData(_session, std::move(data), false, {});
}

void Connection::SendInSession(std::uint32_t session, IPacket::List&& data)
{
    AddUserData(session, std::move(data), false, {});
}

void Connection::SendUrgent(std::uint32_t session, IPacket::List&& data)
{
    AddUserData(session, std::move(data), true, {});
}

void Connection::SendHurrying(std::uint32_t session, IPacket::List&& data, std::vector<std::uint64_t>&& needed)
{
    AddUserData(session, std::move(data), true, std::move(needed));
}

void Connection::AddUserData(std::uint32_t session, IPacket::List&& data, bool urgent, std::vector<std::uint64_t>&& needed)
{
    if (data.empty()) {
        return;
    }
    {
        const std::scoped_lock lock(_sessionMutex);
        if (_lost || session != _session) {
            AddFreeSendPackets(std::move(data));
            return;
        }
        if (urgent) {
            _sendUserData.urgent.push_back({ .message = std::move(data), .needed = std::move(needed) });
        } else {
            _sendUserData.messages.push_back(std::move(data));
        }
    }
    NotifySendPacketsEvent();
}

void Connection::OnLost()
{
    {
        const std::scoped_lock lock(_sessionMutex);
        // Before _lost, and not in Restart: there the threads could still see
        // the old _lost, drain again, and leave the flags set for the next loss.
        _sendDrained = false;
        _recvDrained = false;
        _lost = true;
        _connected = false;
    }
    // Once the mutex was free, a Recv about to wait has seen _lost or is waiting.
    (void)_recvQueue->GetUserData().LockedEmpty();
    _recvQueue->GetUserData().NotifyAll();
    NotifySendPacketsEvent();
}

bool Connection::OnSyn(ConnectionID peer, std::uint32_t instance)
{
    if (IsClosed()) {
        return false;
    }
    if (!_lost) {
        if (instance == _peerInstance) {
            return peer == _destinationId;
        }
        if (!_expectsRestart || _connects) {
            return false;
        }
        LOGGER() << "[" << _key << "]: the other side was started anew";
        {
            const std::scoped_lock lock(_sessionMutex);
            _nextPeer = { .connection = peer, .instance = instance };
        }
        OnLost();
        return true;
    }
    const std::scoped_lock lock(_sessionMutex);
    if (_connects) {
        return false;
    }
    if (_nextPeer.connection != 0 && _nextPeer.instance == instance) {
        return _nextPeer.connection == peer;
    }
    _nextPeer = { .connection = peer, .instance = instance };
    return true;
}

void Connection::OnReset(ConnectionID peer)
{
    // One that is late is about an earlier session.
    if (_lost || IsClosed() || peer == 0 || peer != _destinationId) {
        return;
    }
    LOGGER() << "[" << _key << "]: the other side does not know the connection";
    if (_expectsRestart) {
        OnLost();
    } else {
        Close();
    }
}

bool Connection::Restart(std::stop_token stop)
{
    using namespace std::chrono_literals;
    while (!stop.stop_requested() && !IsClosed()) {
        if (_lost && _sendDrained && _recvDrained) {
            const std::scoped_lock lock(_sessionMutex);
            if (_connects || _nextPeer.connection != 0) {
                _destinationId = _connects ? 0 : _nextPeer.connection;
                _peerInstance = _nextPeer.instance;
                _nextPeer = {};
                _connectionState = _connects ? ConnectionState::SendingSynState : ConnectionState::SendingSynAckState;
                _connected = !_connects;
                _lastPacketReceive = clock::now();
                ++_session;
                _lost = false;
                return true;
            }
        }
        std::this_thread::sleep_for(5ms);
    }
    return false;
}

// Send thread. Packets on their way through the UDPQueue come back to it first
// (ProcessSentPackets).
void Connection::DrainSend()
{
    IPacket::List packets;
    auto [messages, urgent] = GetSendUserData();
    for (auto& message : messages) {
        packets.splice(std::move(message));
    }
    for (auto& given : urgent) {
        packets.splice(std::move(given.message));
    }
    IPacket::List service;
    packets.splice(_sendQueue->Reset(service));
    _servicePackets->splice(std::move(service));
    packets.splice(_inFlightQueue->GetAllPackets());
    _inFlightQueue = std::make_unique<InFlightQueue>(_context);
    AddFreeUserSendPackets(std::move(packets));
    _sendDrained = true;
}

IPacket::List Connection::Send2(std::stop_token stop, IPacket::List&& data)
{
    ZoneScopedN("Connection::Send2");
    Send(std::move(data));
    NotifySendPacketsEvent();

    IPacket::List result;
    {
        ZoneScopedN("Connection::Send2::WaitFreePackets");
        if (_freeUserSendPackets.Wait(stop, [this]() { return IsClosed(); })) {
            _freeUserSendPackets.LockedSwap(result);
        }
    }

    for (auto& packet : result) {
        packet->SetPayloadSize(MaxPayloadSize);
    }

    return result;
}

IPacket::List Connection::Recv(std::stop_token stop, IPacket::List&& freePackets)
{
    ZoneScopedN("Connection::Recv");
    AddFreeRecvPackets(std::move(freePackets));

    IPacket::List result;
    {
        ZoneScopedN("Connection::Recv::WaitUserData");
        LockedList<IPacket::Ptr>& userData = _recvQueue->GetUserData();
        if (userData.Wait(stop, [this]() { return IsClosed() || IsLost(); })) {
            userData.LockedSwap(result);
        }
    }

    return result;
}

IPacket::List Connection::Recv(std::size_t size, std::stop_token stop, IPacket::List&& freePackets)
{
    AddFreeRecvPackets(std::move(freePackets));

    IPacket::List result;
    {
        LockedList<IPacket::Ptr>& userData = _recvQueue->GetUserData();
        while (size > 0 && !stop.stop_requested()) {
            if (userData.WaitFor(stop, [this]() { return IsClosed(); })) {
                IPacket::List packets = userData.LockedTryGenerate(size);
                size -= packets.size();
                result.splice(std::move(packets));
            }
        }
    }

    return result;
}

void Connection::AddFreeRecvPackets(IPacket::List&& freePackets)
{
    if (!freePackets.empty()) {
        for (auto& packet : freePackets) {
            packet->SetPayloadSize(MaxPayloadSize);
        }
        const std::size_t count = freePackets.size();
        _freeRecvPackets.LockedSplice(std::move(freePackets));
        _recvQueue->AddCredit(count);
    }
}

void Connection::AddFreeSendPackets(IPacket::List&& freePackets)
{
    for (auto& packet : freePackets) {
        packet->SetPayloadSize(MaxPayloadSize);
    }
    _freeUserSendPackets.LockedSplice(std::move(freePackets));
    // Wakes a Send2 waiting for free packets.
    _freeUserSendPackets.NotifyAll();
}

Connection::clock::duration Connection::GetSilence() const
{
    return clock::now() - _lastPacketReceive.load();
}

bool Connection::NeedsKeepAlive() const
{
    return clock::now() - _lastPacketSend >= KeepAliveInterval;
}

void Connection::Close()
{
    _closed = true;
    _freeUserSendPackets.NotifyAll();
    _recvQueue->GetUserData().NotifyAll();
}

bool Connection::IsClosed() const
{
    return _closed;
}

bool Connection::CanBeDeleted() const
{
    return _cleanRecvBuffers && _cleanSendBuffers;
}

const ConnectionKey& Connection::GetConnectionKey() const
{
    return _key;
}

OutgoingPacket::List Connection::GetPacketsToSend()
{
    ZoneScopedN("Connection::GetPacketsToSend");
    if (_lost) {
        return {};
    }
    OutgoingPacket::List servicePackets = _sendQueue->GetServicePacketsToSend();

    const std::size_t size = _inFlightQueue->GetNumberPacketToSend();
    if (size == 0) {
        if (!servicePackets.empty()) {
            _lastPacketSend = clock::now();
            _packetsInUdp += servicePackets.size();
        }
        return servicePackets;
    }
    OutgoingPacket::List dataPackets = _sendQueue->GetPacketsToSend(size);
    assert(size >= dataPackets.size());
    // What is left of the allowance stays for the next packets: dropping it made
    // each of them wait for the next interval (up to 25 ms per request).
    _inFlightQueue->OnSend(dataPackets);
    _statistics.AddSendPackets(dataPackets.size());
    servicePackets.splice(std::move(dataPackets));
    if (!servicePackets.empty()) {
        _lastPacketSend = clock::now();
        _packetsInUdp += servicePackets.size();
    }
    return servicePackets;
}

bool Connection::WaitsForTime() const
{
    return !_lost && _inFlightQueue->WaitsForTime();
}

void Connection::SetServicePackets(std::shared_ptr<IPacket::List> servicePackets)
{
    _servicePackets = std::move(servicePackets);
}

void Connection::ProcessSentPackets(OutgoingPacket::List&& packets)
{
    assert(_packetsInUdp >= packets.size());
    _packetsInUdp -= packets.size();
    auto [freeInternalPackets, freePackets] = _inFlightQueue->AddQueue(std::move(packets));

    _servicePackets->splice(std::move(freeInternalPackets));

    if (!freePackets.empty()) {
        for (auto& packet : freePackets) {
            packet->SetPayloadSize(MaxPayloadSize);
        }

        _freeUserSendPackets.LockedSplice(std::move(freePackets));
        _freeUserSendPackets.NotifyAll();
    }
}

void Connection::ProcessRecvPackets()
{
    if (IsClosed()) {
        return;
    }

    if (_lost) {
        // After the send thread: it announces the window.
        if (_sendDrained && !_recvDrained) {
            _freeRecvPackets.LockedSplice(_recvQueue->Reset());
            _recvDrained = true;
        }
        return;
    }

    _recvQueue->ProccessUnorderedPackets();
}

void Connection::SendServicePackets(IPacket::List&& packets)
{
    _statistics.AddAckSendPackets(packets.size());
    _sendQueue->SendPackets(std::move(packets), false);
    NotifySendPacketsEvent();
}

void Connection::SendDataPackets(IPacket::List&& packets)
{
    _sendQueue->SendPackets(std::move(packets), true);
    NotifySendPacketsEvent();
}

void Connection::SendUrgentDataPackets(IPacket::List&& packets, const std::vector<std::uint64_t>& needed)
{
    _sendQueue->Hurry(needed);
    _sendQueue->SendUrgentPackets(std::move(packets));
    NotifySendPacketsEvent();
}

IPacket::Ptr Connection::RecvPacket(IPacket::Ptr&& packet)
{
    ZoneScopedN("Connection::RecvPacket");
    auto [status, freePacket] = _recvQueue->AddPacket(std::move(packet));
    switch (status) {
    case RecvQueueStatus::Full: {
        _statistics.AddOverflowPackets();
        break;
    }
    case RecvQueueStatus::Duplicated: {
        _statistics.AddDuplicatePackets();
        break;
    }
    case RecvQueueStatus::New: {
        _statistics.AddReceivedPackets();
        break;
    }
    default: {
        throw std::runtime_error("Unknown RecvQueueStatus");
    }
    }
    return std::move(freePacket);
}

void Connection::ReSendPackets(OutgoingPacket::List&& packets)
{
    _statistics.AddLostPackets(packets.size());
    _sendQueue->ReSendPackets(std::move(packets));
    NotifySendPacketsEvent();
}

IPacket::List Connection::ProcessAcks()
{
    return _inFlightQueue->ProcessAcks();
}

OutgoingPacket::List Connection::CheckTimeouts()
{
    return _inFlightQueue->CheckTimeouts();
}

void Connection::AddAcks(std::span<SeqNumberType> acks)
{
    _statistics.AddAckReceivedPackets();
    _inFlightQueue->AddAcks(acks);
}

void Connection::SetLastAck(SeqNumberType acks)
{
    _inFlightQueue->SetLastAck(acks);
}

void Connection::SetSendWindowEnd(SeqNumberType end)
{
    _sendQueue->SetWindowEnd(end);
}

IRecvQueue& Connection::GetRecvQueue()
{
    return *_recvQueue;
}

Connection::UserData Connection::GetSendUserData()
{
    const std::scoped_lock lock(_sessionMutex);
    return std::exchange(_sendUserData, {});
}

void Connection::SetDestinationID(ConnectionID destinationId)
{
    _destinationId = destinationId;
}

ConnectionID Connection::GetDestinationID() const
{
    return _destinationId;
}

IPacket::List Connection::GetFreeRecvPackets()
{
    IPacket::List freePackets;
    IPacket::List temp;
    _freeRecvPackets.LockedSwap(temp);
    freePackets.splice(std::move(temp));

    return freePackets;
}

IPacket::List Connection::CleanFreeRecvPackets()
{
    _cleanRecvBuffers = true;
    return GetFreeRecvPackets();
}

IPacket::List Connection::CleanFreeSendPackets()
{
    _cleanSendBuffers = true;
    IPacket::List freePackets = _inFlightQueue->GetAllPackets();

    return freePackets;
}

IPacket::Ptr Connection::GetFreeSendPacket()
{
    if (_servicePackets == nullptr || _servicePackets->empty()) {
        return nullptr;
    }
    IPacket::Ptr packet = std::move(_servicePackets->back());
    _servicePackets->pop_back();
    return packet;
}

void Connection::AddFreeUserSendPackets(IPacket::List&& freePackets)
{
    if (!freePackets.empty()) {
        for (auto& packet : freePackets) {
            packet->SetPayloadSize(MaxPayloadSize);
        }

        _freeUserSendPackets.LockedSplice(std::move(freePackets));
        _freeUserSendPackets.NotifyAll();
    }
}

void Connection::NotifySendPacketsEvent() const
{
    for (ConnectionEvents& subscriber : _eventSubscribers) {
        subscriber.OnSendPacket();
    }
}

void Connection::Run()
{
    ZoneScopedN("Connection::Run");
    if (_lost) {
        if (!_sendDrained && _packetsInUdp == 0) {
            DrainSend();
        }
        return;
    }
    ConnectionState current = _connectionState;
    const auto& connectionState = _states[current];
    // The receive thread may change the state meanwhile (OnRecvPackets). Its
    // change stands: it came from the other side, ours from the old state.
    if (clock::now() - _lastPacketReceive.load() > connectionState->GetTimeout()) {
        _connectionState.compare_exchange_strong(current, connectionState->OnTimeOut(*this));
        _lastPacketReceive = clock::now();
    } else {
        _connectionState.compare_exchange_strong(current, connectionState->SendPackets(*this));
        connectionState->ProcessInflightPackets(*this);
    }
}
} // namespace FastTransport::Protocol
