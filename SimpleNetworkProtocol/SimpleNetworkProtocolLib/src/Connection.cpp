#include "Connection.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ConnectionContext.hpp"
#include "ConnectionEvents.hpp"
#include "ConnectionKey.hpp"
#include "ConnectionLog.hpp"
#include "ConnectionState.hpp"
#include "Handshake.hpp"
#include "HeaderTypes.hpp"
#include "Hkdf.hpp"
#include "IConnectionState.hpp"
#include "IInFlightQueue.hpp"
#include "IPacket.hpp"
#include "IRecvQueue.hpp"
#include "ISendQueue.hpp"
#include "IStatistics.hpp"
#include "InFlightQueue.hpp"
#include "KeyRing.hpp"
#include "Logger.hpp"
#include "OutgoingPacket.hpp"
#include "PacketNumber.hpp"
#include "RecvQueue.hpp"
#include "RecvQueueStatus.hpp"
#include "SendQueue.hpp"
#include "Statistics.hpp"

namespace FastTransport::Protocol {
class ConnectionAddr;
} // namespace FastTransport::Protocol

namespace FastTransport::Protocol {

Connection::Connection(ConnectionState state, const ConnectionAddr& addr, ConnectionID myID, ConnectionEvents& subscriber)
    : Connection(state, addr, myID, subscriber, FirstPacketNumber, RecvQueue::DefaultSlots)
{
}

Connection::Connection(ConnectionState state, const ConnectionAddr& addr, ConnectionID myID, ConnectionEvents& subscriber, PacketNumber firstNumber, std::size_t receiveSlots)
    : _context(std::make_shared<ConnectionContext>())
    , _address(addr)
    , _id(myID)
    , _lastPacketReceive(clock::now())
    , _lastPacketSend(clock::now())
    , _inFlightQueue(std::make_unique<InFlightQueue>(_context, firstNumber))
    , _recvQueue(std::make_unique<RecvQueue>(firstNumber, receiveSlots))
    , _sendQueue(std::make_unique<SendQueue>(firstNumber))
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
}

Connection::~Connection() = default;

IPacket::List Connection::OnRecvPackets(IPacket::Ptr&& packet)
{
    IPacket::List packets;
    packets.push_back(std::move(packet));
    return OnRecvPackets(std::move(packets));
}

IPacket::List Connection::OnRecvPackets(IPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    ZoneScopedN("Connection::OnRecvPackets");
    if (_lost) {
        return std::move(packets);
    }
    // The SYN is repeated some time after the last one, whatever comes meanwhile: the other
    // side may be connected and send, but its SYN-ACK got lost.
    if (_connectionState != ConnectionState::WaitingSynAckState) {
        _lastPacketReceive = clock::now();
    }

    IPacket::List freePackets;
    ConnectionState known = _connectionState;
    IConnectionState* state = _states.at(known).get();
    // Anything else may let this side send more, or asks for an answer.
    const bool onlyData = std::ranges::all_of(packets, [](const IPacket::Ptr& packet) { return packet->GetPacketType() == PacketType::Data; });
    for (auto& packet : packets) {
        // The send thread may have changed it.
        if (const ConnectionState current = _connectionState; current != known) {
            known = current;
            state = _states.at(known).get();
        }
        auto [next, unused] = state->OnRecvPackets(std::move(packet), *this);
        if (next != known) {
            _connectionState = next;
        }
        if (!unused.empty()) {
            freePackets.splice(std::move(unused));
        }
    }

    IPacket::List temp;
    _freeRecvPackets.LockedSwap(temp);
    freePackets.splice(std::move(temp));

    // In this order, and once for all: one acknowledgement tells of all packets that
    // are in order. With one for each packet, the send thread did nothing else.
    ProcessRecvPackets();
    if (onlyData) {
        for (ConnectionEvents& subscriber : _eventSubscribers) {
            subscriber.OnSendAck();
        }
    } else {
        NotifySendPacketsEvent();
    }
    return freePackets;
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
    return _sendPool->WaitAndTakeAll(stop, [this] { return IsClosed(); });
}

IPacket::List Connection::TryGetFreeSendPackets()
{
    return _sendPool->TakeAll();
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
    // Here and not in the send thread, which has the most to do. The other side may
    // not be known yet: see GetSendUserData.
    UserData::Message message { .packets = std::move(data), .destination = _destinationId };
    for (auto& packet : message.packets) {
        packet->SetPacketType(PacketType::Data);
        packet->SetSrcConnectionID(_id);
        packet->SetDstConnectionID(message.destination);
        packet->SetAddr(_address);
    }
    {
        const std::scoped_lock lock(_sessionMutex);
        if (_lost || IsClosed() || session != _session) {
            AddFreeSendPackets(std::move(message.packets));
            return;
        }
        if (urgent) {
            _sendUserData.urgent.push_back({ .message = std::move(message), .needed = std::move(needed) });
        } else {
            _sendUserData.messages.push_back(std::move(message));
        }
    }
    NotifySendPacketsEvent();
}

void Connection::OnLost()
{
    {
        const std::scoped_lock lock(_sessionMutex);
        MarkLost();
    }
    WakeAfterLoss();
}

void Connection::MarkLost()
{
    if (_lost) {
        return;
    }
    // Before _lost, and not in Restart: there the threads could still see
    // the old _lost, drain again, and leave the flags set for the next loss.
    _sendDrained = false;
    _recvDrained = false;
    _lost = true;
    _connected = false;
}

void Connection::WakeAfterLoss()
{
    // Once the mutex was free, a Recv about to wait has seen _lost or is waiting.
    (void)_recvQueue->GetUserData().LockedEmpty();
    _recvQueue->GetUserData().NotifyAll();
    NotifySendPacketsEvent();
}

void Connection::SetKeys(std::shared_ptr<const KeyRing> keys)
{
    _keys = std::move(keys);
    if (_keys != nullptr && _connects) {
        BeginHandshake();
    }
}

bool Connection::AnswerHello(std::shared_ptr<const KeyRing> keys, const Handshake::Message& hello)
{
    _keys = std::move(keys);
    return _keys == nullptr || Answer(_destinationId, _peerInstance, hello);
}

void Connection::BeginHandshake()
{
    ForgetSecret();
    _handshake.emplace(_keys);
    _handshakeMessage = _handshake->MakeHello({ .connecting = _id, .instance = _instance });
}

bool Connection::Answer(ConnectionID peer, std::uint32_t instance, const Handshake::Message& hello)
{
    auto answered = Handshake::Answer(*_keys, hello, { .connecting = peer, .accepting = _id, .instance = instance });
    if (!answered) {
        return false;
    }
    _handshakeMessage = answered->answer;
    ForgetSecret();
    _secret = answered->secret;
    Wipe(answered->secret);
    return true;
}

std::optional<Secret> Connection::TakeSecret()
{
    const std::scoped_lock lock(_sessionMutex);
    auto secret = _secret;
    ForgetSecret();
    return secret;
}

void Connection::ForgetSecret()
{
    if (_secret) {
        Wipe(*_secret);
        _secret.reset();
    }
}

std::vector<std::byte> Connection::GetHandshakeMessage()
{
    const std::scoped_lock lock(_sessionMutex);
    return _handshakeMessage ? std::vector<std::byte>(_handshakeMessage->begin(), _handshakeMessage->end()) : std::vector<std::byte>();
}

bool Connection::FinishHandshake(ConnectionID peer, std::span<const std::byte> answer)
{
    if (_keys == nullptr) {
        return true;
    }
    const std::scoped_lock lock(_sessionMutex);
    if (!_handshake) {
        return false;
    }
    _secret = _handshake->Finish(answer, { .connecting = _id, .accepting = peer, .instance = _instance });
    if (!_secret) {
        return false;
    }
    // With its X25519 key and what was recorded the secret could be made again.
    _handshake.reset();
    return true;
}

bool Connection::OnSyn(ConnectionID peer, std::uint32_t instance, const Handshake::Message& hello)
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
        LOGGER() << "[" << GetConnectionKey() << "]: the other side begins a new session";
        {
            // Together: Restart in another thread may wait for both (Abandon).
            const std::scoped_lock lock(_sessionMutex);
            _nextPeer = { .connection = peer, .instance = instance, .hello = hello };
            MarkLost();
        }
        WakeAfterLoss();
        return true;
    }
    const std::scoped_lock lock(_sessionMutex);
    if (_connects) {
        return false;
    }
    if (_nextPeer.connection != 0 && _nextPeer.instance == instance) {
        return _nextPeer.connection == peer;
    }
    _nextPeer = { .connection = peer, .instance = instance, .hello = hello };
    return true;
}

void Connection::OnReset(ConnectionID peer)
{
    // One that is late is about an earlier session.
    if (_lost || IsClosed() || peer == 0 || peer != _destinationId) {
        return;
    }
    LOGGER() << "[" << GetConnectionKey() << "]: the other side does not know the connection, or has ended the session";
    if (_expectsRestart) {
        OnLost();
    } else {
        Close();
    }
}

void Connection::Abandon()
{
    if (_lost || IsClosed()) {
        return;
    }
    if (!_expectsRestart) {
        Close();
        return;
    }
    const ConnectionID peer = _destinationId;
    for (ConnectionEvents& subscriber : _eventSubscribers) {
        // Only the receiver ends a session: once it is lost, the send thread takes the
        // queues away that the receiver uses while it takes packets.
        subscriber.RunAsReceiver([this] { OnLost(); });
        subscriber.OnAbandoned(GetConnectionKey(), peer);
    }
}

void Connection::DropReceived()
{
    IPacket::List received;
    _recvQueue->GetUserData().LockedSwap(received);
    AddFreeRecvPackets(std::move(received));
}

void Connection::BeginNewIdentity()
{
    for (ConnectionEvents& subscriber : _eventSubscribers) {
        _id = subscriber.OnNewSession(GetConnectionKey());
    }
    // The other side takes a SYN of the same instance for a repeated one.
    ++_instance;
}

bool Connection::Restart(std::stop_token stop)
{
    using namespace std::chrono_literals;
    while (!stop.stop_requested() && !IsClosed()) {
        if (_lost && _sendDrained && _recvDrained) {
            // The application need not have taken all of it: it ends the session at a message it
            // cannot read. The receiver adds nothing more.
            DropReceived();
            if (_connects) {
                // Without the mutex: the receiver locks the one of the context first.
                BeginNewIdentity();
            }
            const std::scoped_lock lock(_sessionMutex);
            if (!_connects && _nextPeer.connection != 0 && _keys != nullptr && !Answer(_nextPeer.connection, _nextPeer.instance, _nextPeer.hello)) {
                _nextPeer = {};
            }
            if (_connects || _nextPeer.connection != 0) {
                if (_connects && _keys != nullptr) {
                    BeginHandshake();
                }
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
        packets.splice(std::move(message.packets));
    }
    for (auto& given : urgent) {
        packets.splice(std::move(given.message.packets));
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

    ZoneScopedN("Connection::Send2::WaitFreePackets");
    return GetFreeSendPackets(stop);
}

IPacket::List Connection::Recv(std::stop_token stop, IPacket::List&& freePackets)
{
    ZoneScopedN("Connection::Recv");
    AddFreeRecvPackets(std::move(freePackets));

    IPacket::List result;
    {
        ZoneScopedN("Connection::Recv::WaitUserData");
        LockedList<IPacket::Ptr>& userData = _recvQueue->GetUserData();
        if (userData.Wait(stop, [this] { return IsClosed() || IsLost(); })) {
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
            if (userData.WaitFor(stop, [this] { return IsClosed(); })) {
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
            packet->SetWholePayload();
        }
        const std::size_t count = freePackets.size();
        _freeRecvPackets.LockedSplice(std::move(freePackets));
        _recvQueue->AddCredit(count);
    }
}

void Connection::ReleaseUnusedOf(const std::shared_ptr<SendPool>& pool)
{
    _otherPools.LockedPushBack(std::weak_ptr<SendPool>(pool));
}

void Connection::ReleaseUnused(clock::time_point now)
{
    _sendPool->ReleaseUnused(now);
    Containers::MultiList<std::weak_ptr<SendPool>> pools;
    _otherPools.LockedSwap(pools);
    for (const auto& other : pools) {
        if (const auto pool = other.lock()) {
            pool->ReleaseUnused(now);
        }
    }
    _otherPools.LockedSplice(std::move(pools));
}

void Connection::AddFreeSendPackets(IPacket::List&& freePackets)
{
    _sendPool->GiveBack(std::move(freePackets));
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
    // Once the mutex was free, a GetFreeSendPackets about to wait has seen _closed
    // or is waiting.
    (void)_sendPool->CountFree();
    _sendPool->WakeAll();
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

ConnectionKey Connection::GetConnectionKey() const
{
    return { _address, _id };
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
        WriteLog(0, 0);
        OnSend(servicePackets);
        return servicePackets;
    }
    OutgoingPacket::List dataPackets = _sendQueue->GetPacketsToSend(size);
    assert(size >= dataPackets.size());
    // What is left of the allowance stays for the next packets: dropping it made
    // each of them wait for the next interval (up to 25 ms per request).
    _inFlightQueue->OnSend(dataPackets);
    _statistics.AddSendPackets(dataPackets.size());
    WriteLog(size, dataPackets.size());
    servicePackets.splice(std::move(dataPackets));
    OnSend(servicePackets);
    return servicePackets;
}

void Connection::WriteLog(std::size_t allowed, std::size_t sent)
{
    const std::chrono::seconds interval(_context->GetInt(Settings::LogInterval));
    if (interval == std::chrono::seconds::zero()) {
        return;
    }
    using Wait = ConnectionLog::Wait;
    Wait wait = Wait::Nothing;
    if (allowed == 0) {
        wait = _inFlightQueue->WaitsForTime() ? Wait::Pace : Wait::SendWindow;
    } else if (sent < allowed) {
        wait = Wait::ReceiveWindow;
        if (!_sendQueue->HasPacketsToSend()) {
            wait = _sendPool->CountFree() == 0 ? Wait::FreePackets : Wait::Data;
        }
    }
    const auto now = clock::now();
    _log.Note(wait, now);
    if (_log.IsDue(interval, now)) {
        const std::string line = _log.Take(_statistics, _inFlightQueue->GetSpeedController(), _recvQueue->CountOutOfOrder(), now);
        if (!line.empty()) {
            LOGGER() << "[" << GetConnectionKey() << "]: " << line;
        }
    }
}

void Connection::OnSend(OutgoingPacket::List& packets)
{
    if (packets.empty()) {
        return;
    }
    for (auto& packet : packets) {
        packet.SetSender(_number);
    }
    _lastPacketSend = clock::now();
    _packetsInUdp += packets.size();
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

    _sendPool->GiveBack(std::move(freePackets));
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
    const std::size_t bytes = packet->GetPayload().size();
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
        _statistics.AddReceivedBytes(bytes);
        break;
    }
    default: {
        CountDroppedPacket();
        break;
    }
    }
    return std::move(freePacket);
}

IPacket::List Connection::ProcessAcks()
{
    IPacket::List freePackets = _inFlightQueue->ProcessAcks();
    _linkPackets = _inFlightQueue->GetSpeedController().GetLinkPackets();
    return freePackets;
}

IInFlightQueue::Repeated Connection::CheckTimeouts()
{
    return _inFlightQueue->CheckTimeouts();
}

void Connection::ReSendPackets(IInFlightQueue::Repeated&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved): its parts are
{
    _statistics.AddLostPackets(packets.lost.size());
    _sendQueue->ReSendPackets(std::move(packets.lost));
    _sendQueue->ReSendPackets(std::move(packets.copies));
    NotifySendPacketsEvent();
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
    UserData data;
    {
        const std::scoped_lock lock(_sessionMutex);
        data = std::exchange(_sendUserData, {});
    }
    const ConnectionID destination = _destinationId;
    const auto correct = [destination](UserData::Message& message) {
        if (message.destination == destination) {
            return;
        }
        for (auto& packet : message.packets) {
            packet->SetDstConnectionID(destination);
        }
        message.destination = destination;
    };
    std::ranges::for_each(data.messages, correct);
    std::ranges::for_each(data.urgent, correct, &UserData::Urgent::message);
    return data;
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
    _sendPool->GiveBack(std::move(freePackets));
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
    // The receiver may change the state meanwhile (OnRecvPackets). Its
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
