#include "Connection.hpp"
#include <Tracy.hpp>

#include <array>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <span>
#include <stdexcept>
#include <stop_token>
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
    , _inFlightQueue(std::make_unique<InFlightQueue>(_context))
    , _recvQueue(std::make_unique<RecvQueue>())
    , _sendQueue(std::make_unique<SendQueue>())
    , _closed(false)
    , _cleanRecvBuffers(false)
    , _cleanSendBuffers(false)
    , _connectionState(state)
    , _eventSubscribers({ subscriber })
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
    if (!data.empty()) {
        _sendUserData.LockedSplice(std::move(data));
        NotifySendPacketsEvent();
    }
}

IPacket::List Connection::Send2(std::stop_token stop, IPacket::List&& data)
{
    ZoneScopedN("Connection::Send2");
    if (!data.empty()) {
        _sendUserData.LockedSplice(std::move(data));
    }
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
    if (!freePackets.empty()) {
        _freeRecvPackets.LockedSplice(std::move(freePackets));
    }

    IPacket::List result;
    {
        ZoneScopedN("Connection::Recv::WaitUserData");
        LockedList<IPacket::Ptr>& userData = _recvQueue->GetUserData();
        if (userData.Wait(stop, [this]() { return IsClosed(); })) {
            userData.LockedSwap(result);
        }
    }

    return result;
}

IPacket::List Connection::Recv(std::size_t size, std::stop_token stop, IPacket::List&& freePackets)
{
    if (!freePackets.empty()) {
        _freeRecvPackets.LockedSplice(std::move(freePackets));
    }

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
        _freeRecvPackets.LockedSplice(std::move(freePackets));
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
    OutgoingPacket::List servicePackets = _sendQueue->GetServicePacketsToSend();

    std::size_t size = _inFlightQueue->GetNumberPacketToSend();
    if (size == 0) {
        return servicePackets;
    }
    OutgoingPacket::List dataPackets = _sendQueue->GetPacketsToSend(size);
    assert(size >= dataPackets.size());
    size -= dataPackets.size();
    // Keep the rest of this interval's quota: dropping it made every packet
    // after the first wait for the next interval (up to 25 ms per request).
    _inFlightQueue->RevertNumberPacketToSend(size);
    _statistics.AddSendPackets(dataPackets.size());
    servicePackets.splice(std::move(dataPackets));
    return servicePackets;
}

void Connection::SetInternalFreePackets(IPacket::List&& freeInternalSendPackets, IPacket::List&& freeRecvPackets)
{
    _freeInternalSendPackets.splice(std::move(freeInternalSendPackets));
    _freeRecvPackets.LockedSplice(std::move(freeRecvPackets));
}

void Connection::ProcessSentPackets(OutgoingPacket::List&& packets)
{
    auto [freeInternalPackets, freePackets] = _inFlightQueue->AddQueue(std::move(packets));

    _freeInternalSendPackets.splice(std::move(freeInternalPackets));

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

IRecvQueue& Connection::GetRecvQueue()
{
    return *_recvQueue;
}

IPacket::List Connection::GetSendUserData()
{
    IPacket::List result;
    _sendUserData.LockedSwap(result);
    return result;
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
    if (_freeInternalSendPackets.empty()) {
        return nullptr;
    }
    IPacket::Ptr packet = std::move(_freeInternalSendPackets.back());
    _freeInternalSendPackets.pop_back();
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
