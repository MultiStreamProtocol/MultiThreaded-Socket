#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stop_token>
#include <unordered_map>
#include <vector>

#include "ConnectionContext.hpp"
#include "ConnectionKey.hpp"
#include "ConnectionLog.hpp"
#include "ConnectionState.hpp"
#include "Handshake.hpp"
#include "HeaderTypes.hpp"
#include "Hkdf.hpp"
#include "IConnectionInternal.hpp"
#include "IPacket.hpp"
#include "IStatistics.hpp"
#include "KeyRing.hpp"
#include "LockedList.hpp"
#include "OutgoingPacket.hpp"
#include "PacketNumber.hpp"
#include "SendPool.hpp"
#include "Statistics.hpp"

namespace FastTransport::Protocol {

class ConnectionAddr;

} // namespace FastTransport::Protocol

namespace FastTransport::Protocol {

using namespace std::chrono_literals;
using FastTransport::Containers::LockedList;

class ISendQueue;
class IInFlightQueue;
class IRecvQueue;
class IConnectionState;
class ConnectionEvents;

class Connection final : public IConnectionInternal {
    using clock = std::chrono::steady_clock;

public:
    using Ptr = std::shared_ptr<Connection>;

    Connection(ConnectionState state, const ConnectionAddr& addr, ConnectionID myID, ConnectionEvents& subscriber);
    // For tests: the packets of the first session are numbered from `firstNumber` on,
    // in both directions. The other side must do the same.
    // `receiveSlots`: how many packets may be on their way to this side (RecvQueue::CountSlots).
    Connection(ConnectionState state, const ConnectionAddr& addr, ConnectionID myID, ConnectionEvents& subscriber, PacketNumber firstNumber, std::size_t receiveSlots);
    Connection(const Connection& that) = delete;
    Connection(Connection&& that) = delete;
    Connection& operator=(const Connection& that) = delete;
    Connection& operator=(Connection&& that) = delete;
    ~Connection() override;

    [[nodiscard]] bool IsConnected() const override;
    void SetConnected(bool connected) override;
    [[nodiscard]] const IStatistics& GetStatistics() const override;
    [[nodiscard]] Statistics& GetStatistics();

    [[nodiscard]] ConnectionContext& GetContext() override;

    [[nodiscard]] IPacket::List GetFreeSendPackets(std::stop_token stop) override;
    [[nodiscard]] IPacket::List TryGetFreeSendPackets() override;
    [[nodiscard]] std::shared_ptr<SendPool> GetSendPool() override { return _sendPool; }
    void Send(IPacket::List&& data) override;
    [[nodiscard]] IPacket::List Send2(std::stop_token stop, IPacket::List&& data) override;
    [[nodiscard]] IPacket::List Recv(std::stop_token stop, IPacket::List&& freePackets) override;
    [[nodiscard]] IPacket::List Recv(std::size_t size, std::stop_token stop, IPacket::List&& freePackets) override;

    void ReleaseUnusedOf(const std::shared_ptr<SendPool>& pool) override;
    // The thread that receives.
    void ReleaseUnused(clock::time_point now);
    void AddFreeRecvPackets(IPacket::List&& freePackets) override;
    void AddFreeSendPackets(IPacket::List&& freePackets) override;

    [[nodiscard]] clock::duration GetSilence() const override;
    [[nodiscard]] std::size_t GetLinkPackets() const override { return _linkPackets; }
    void Close() override;
    [[nodiscard]] bool IsClosed() const override;
    [[nodiscard]] bool CanBeDeleted() const;

    void ExpectRestart() override { _expectsRestart = true; }
    [[nodiscard]] bool IsLost() const override { return _lost; }
    [[nodiscard]] bool Restart(std::stop_token stop) override;
    void Abandon() override;
    [[nodiscard]] std::uint32_t GetSession() const override { return _session; }
    void SendInSession(std::uint32_t session, IPacket::List&& data) override;
    void SendUrgent(std::uint32_t session, IPacket::List&& data) override;
    void SendHurrying(std::uint32_t session, IPacket::List&& data, std::vector<std::uint64_t>&& needed) override;

    // Receive thread. A SYN came from the address of the other side: `peer`
    // is its connection, `instance` the FastTransportContext it belongs to.
    // Returns false if the SYN is not about this connection. Otherwise the caller
    // passes it on (OnRecvPackets).
    [[nodiscard]] bool OnSyn(ConnectionID peer, std::uint32_t instance, const Handshake::Message& hello);
    // Before the connection is used, after SetInstance: the other side has to prove that
    // it has one of them.
    void SetKeys(std::shared_ptr<const KeyRing> keys);
    // The same for the side that accepts: answers `hello`. Returns false if that cannot
    // be answered.
    [[nodiscard]] bool AnswerHello(std::shared_ptr<const KeyRing> keys, const Handshake::Message& hello);
    [[nodiscard]] std::optional<Secret> TakeSecret() override;
    [[nodiscard]] std::vector<std::byte> GetHandshakeMessage() override;
    [[nodiscard]] bool FinishHandshake(ConnectionID peer, std::span<const std::byte> answer) override;
    [[nodiscard]] bool HasKeys() const override { return _keys != nullptr; }
    // The other side does not know the connection `peer` of ours (receiver).
    void OnReset(ConnectionID peer);
    void SetPeerInstance(std::uint32_t instance) { _peerInstance = instance; }
    // What our SYN carries.
    void SetInstance(std::uint32_t instance) { _instance = instance; }
    [[nodiscard]] std::uint32_t GetInstance() const override { return _instance; }

    // Receive thread. They came for this connection, in this order; those with data go
    // to the application if they are next. Returns the ones that are free.
    [[nodiscard]] IPacket::List OnRecvPackets(IPacket::List&& packets);
    [[nodiscard]] IPacket::List OnRecvPackets(IPacket::Ptr&& packet);

    [[nodiscard]] ConnectionKey GetConnectionKey() const override;
    // Of the process, never used again.
    [[nodiscard]] std::uint32_t GetNumber() const noexcept { return _number; }
    [[nodiscard]] OutgoingPacket::List GetPacketsToSend();

    // Send thread: GetPacketsToSend may give more after SpeedController::PaceInterval.
    [[nodiscard]] bool WaitsForTime() const;
    // The packets for SYN and acknowledgements, shared by all connections of a
    // FastTransportContext. Used only in its send thread.
    void SetServicePackets(std::shared_ptr<IPacket::List> servicePackets);

    void ProcessSentPackets(OutgoingPacket::List&& packets);
    void ProcessRecvPackets();

    void Run();

    void SendDataPackets(IPacket::List&& packets) override;
    void SendUrgentDataPackets(IPacket::List&& packets, const std::vector<std::uint64_t>& needed) override;
    void SendServicePackets(IPacket::List&& packets) override;

    [[nodiscard]] IPacket::Ptr RecvPacket(IPacket::Ptr&& packet) override;
    void CountDroppedPacket() override { _statistics.AddDroppedPackets(); }

    [[nodiscard]] IPacket::List ProcessAcks() override;
    [[nodiscard]] IInFlightQueue::Repeated CheckTimeouts() override;
    void ReSendPackets(IInFlightQueue::Repeated&& packets) override;
    void AddAcks(std::span<SeqNumberType> acks) override;
    void SetLastAck(SeqNumberType acks) override;
    void SetSendWindowEnd(SeqNumberType end) override;

    IRecvQueue& GetRecvQueue() override;
    UserData GetSendUserData() override;

    void SetDestinationID(ConnectionID destinationId) override;
    [[nodiscard]] ConnectionID GetDestinationID() const override;

    [[nodiscard]] IPacket::List GetFreeRecvPackets();

    [[nodiscard]] IPacket::List CleanFreeRecvPackets();
    [[nodiscard]] IPacket::List CleanFreeSendPackets();

    IPacket::Ptr GetFreeSendPacket() override;
    void AddFreeUserSendPackets(IPacket::List&& freePackets) override;

    void NotifySendPacketsEvent() const override;
    [[nodiscard]] bool NeedsKeepAlive() const override;

private:
    inline static std::atomic<std::uint32_t> _lastNumber { 0 };
    const std::uint32_t _number = ++_lastNumber;
    std::shared_ptr<ConnectionContext> _context;
    const ConnectionAddr _address; // of the other side
    // Another one in each session of the side that connects (Restart).
    std::atomic<ConnectionID> _id;

    std::shared_ptr<IPacket::List> _servicePackets;
    LockedList<IPacket::Ptr> _freeRecvPackets;
    LockedList<std::weak_ptr<SendPool>> _otherPools; // of ReleaseUnusedOf

    std::atomic<clock::time_point> _lastPacketReceive;
    static_assert(decltype(_lastPacketReceive)::is_always_lock_free);
    clock::time_point _lastPacketSend; // send thread

    std::unique_ptr<IInFlightQueue> _inFlightQueue;
    // Of its SpeedController, which is for the send thread only.
    std::atomic<std::size_t> _linkPackets { 0 };
    std::unique_ptr<IRecvQueue> _recvQueue;
    std::unique_ptr<ISendQueue> _sendQueue;

    // Shared packets may come back after the connection is gone.
    std::shared_ptr<SendPool> _sendPool = std::make_shared<SendPool>();

    std::atomic<bool> _connected { false };
    std::atomic<bool> _closed;
    std::atomic<bool> _cleanRecvBuffers;
    std::atomic<bool> _cleanSendBuffers;

    std::atomic<ConnectionState> _connectionState;
    std::unordered_map<ConnectionState, std::unique_ptr<IConnectionState>> _states;
    Statistics _statistics;
    ConnectionLog _log; // send thread

    UserData _sendUserData; // under _sessionMutex

    void AddUserData(std::uint32_t session, IPacket::List&& data, bool urgent, std::vector<std::uint64_t>&& needed);

    std::atomic<ConnectionID> _destinationId { 0 };

    // Send thread: they go to the UDPQueue.
    void OnSend(OutgoingPacket::List& packets);
    // Send thread, for ConnectionLog: `sent` packets go of `allowed`.
    void WriteLog(std::size_t allowed, std::size_t sent);
    void OnLost();
    // Under _sessionMutex. Nothing if it is lost already.
    void MarkLost();
    // After MarkLost, without the mutex.
    void WakeAfterLoss();
    // For Restart, while nothing is sent or received.
    void DropReceived();
    void BeginNewIdentity();
    void DrainSend();

    struct Peer {
        ConnectionID connection = 0; // 0: none
        std::uint32_t instance = 0;
        Handshake::Message hello {};
    } __attribute__((aligned(128)));
    const bool _connects;
    std::uint32_t _instance = 0;
    std::atomic<bool> _expectsRestart { false };
    // Send and SendInSession see _lost and _session under the mutex, so nothing
    // is added to _sendUserData once the connection is lost.
    std::mutex _sessionMutex;
    std::atomic<bool> _lost { false };
    std::atomic<std::uint32_t> _session { 0 };
    std::uint32_t _peerInstance = 0; // receiver, or under _sessionMutex
    Peer _nextPeer; // under _sessionMutex

    std::shared_ptr<const KeyRing> _keys; // null: none
    // Under _sessionMutex, for the current session.
    std::optional<Handshake> _handshake; // only of the side that connects
    std::optional<Handshake::Message> _handshakeMessage;
    std::optional<Secret> _secret;

    // Under _sessionMutex, or before the connection is used.
    void BeginHandshake();
    void ForgetSecret();
    [[nodiscard]] bool Answer(ConnectionID peer, std::uint32_t instance, const Handshake::Message& hello);
    // The queues hold nothing of the lost session: set by the send thread, then
    // by the receiver.
    std::atomic<bool> _sendDrained { false };
    std::atomic<bool> _recvDrained { false };
    std::size_t _packetsInUdp = 0; // send thread

    std::vector<std::reference_wrapper<ConnectionEvents>> _eventSubscribers;
};
} // namespace FastTransport::Protocol
