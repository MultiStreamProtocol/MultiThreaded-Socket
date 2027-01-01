#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <stop_token>
#include <thread>
#include <unordered_map>
#include <vector>

#include "Connection.hpp"
#include "ConnectionEvents.hpp"
#include "ConnectionKey.hpp"
#include "Handshake.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "IncomingSyns.hpp"
#include "KeyRing.hpp"
#include "OutgoingPacket.hpp"
#include "SpinLock.hpp"
#include "UDPQueue.hpp"
#include "UDPQueueEvents.hpp"

namespace FastTransport::Protocol {
class ConnectionAddr;
} // namespace FastTransport::Protocol

namespace FastTransport::Protocol {

class FastTransportContext : public ConnectionEvents, public UDPQueueEvents {
public:
    FastTransportContext(const ConnectionAddr& address, std::size_t payloadSize);
    // Connects only with programs that have one of `keys`, if that is not null.
    FastTransportContext(const ConnectionAddr& address, std::size_t payloadSize, std::shared_ptr<const KeyRing> keys);
    // `receiveMemory`: bytes of data that may be on their way to this side in a connection, if
    // the application gives it enough packets. What comes after a lost packet waits for
    // it, so with loss it is two or three times what the link holds.
    FastTransportContext(const ConnectionAddr& address, std::size_t payloadSize, std::shared_ptr<const KeyRing> keys, std::uint64_t receiveMemory);
    // More than PacketPools::DefaultRecv packets carry.
    static constexpr std::uint64_t DefaultReceiveMemory = 64ULL * 1024 * 1024;
    FastTransportContext(const FastTransportContext& that) = delete;
    FastTransportContext(FastTransportContext&& that) = delete;
    FastTransportContext& operator=(const FastTransportContext& that) = delete;
    FastTransportContext& operator=(FastTransportContext&& that) = delete;
    ~FastTransportContext() override = default;

    IPacket::List OnReceive(IPacket::List&& packet);

    // A connection is made, and its SYN answered, only here.
    IConnection::Ptr Accept(std::stop_token stop);
    IConnection::Ptr Connect(const ConnectionAddr& dstAddr);
    // With those that wait for Accept.
    [[nodiscard]] std::size_t GetConnectionCount() const;

    void OnSendPacket() override;
    void RunAsReceiver(const std::function<void()>& work) override;
    void OnAbandoned(const ConnectionKey& key, ConnectionID peer) override;
    [[nodiscard]] ConnectionID OnNewSession(const ConnectionKey& key) override;
    void OnOutgoingPackets() override;
    // The thread of a socket: processes what was received, unless another thread does. That
    // one takes the new packets too, so nobody waits.
    void OnIncomingPackets() override;

private:
    static constexpr int ThreadCount = 4;
    // The packets are created here, at start, and shared by the connections.
    // What the transport needs to receive with, whatever the applications hold.
    // With larger packets fewer would do, but InitialWindow of them may arrive at once.
    static constexpr int RecvPacketsPerThread = 2048;
    static constexpr int LeastRecvPacketsPerThread = 1024;
    [[nodiscard]] static int GetRecvPacketsPerThread(std::size_t payloadSize);
    // What a send thread takes at once: two calls of Socket::SendMsg. With more, one
    // thread takes all there is, and the packets wait for it while the others idle.
    static constexpr int SendPacketsPerThread = 128;
    // They come back as soon as they are sent.
    static constexpr std::size_t ServicePackets = 2000;

    // For the time in which nothing is received: closed connections, packets given back.
    static constexpr std::chrono::milliseconds HousekeepingInterval { 50 };

    // Whoever has it is the receiver for now: the only one to use _freeRecvPackets and
    // the receiving side of the connections. A thread of a socket does not wait for it.
    std::mutex _receiving;
    IPacket::List _freeRecvPackets;
    IPacket::List _freeSendPackets;
    std::shared_ptr<IPacket::List> _servicePackets;

    mutable std::shared_mutex _connectionsMutex;
    std::unordered_map<ConnectionKey, std::shared_ptr<Connection>, ConnectionKey::HashFunction> _connections;
    // Has a mutex of its own, always locked after _connectionsMutex. A SYN moves
    // from here to _connections under the exclusive lock, so a repeated one finds
    // it in one of the two.
    IncomingSyns _incomingSyns;

    OutgoingPacket::List Send(std::stop_token stop, OutgoingPacket::List& packets);

    std::atomic_bool _readySend { true };
    // Send thread: a connection may send more without a new event.
    bool _waitsForTime = false;
    using Mutex = FastTransport::Thread::SpinLock;
    mutable Mutex _mutex;
    std::condition_variable_any _condition;

    struct UnknownConnection {
        ConnectionAddr address;
        ConnectionID peer;
        ConnectionID connection;
    } __attribute__((aligned(128)));
    static constexpr std::size_t MaxResets = 100;
    std::mutex _resetsMutex;
    std::vector<UnknownConnection> _resets;
    // Tells this context from the one that had the address before it.
    std::uint32_t _instance;
    const std::shared_ptr<const KeyRing> _keys;
    const std::size_t _receiveSlots;
    // Receiver: when it last wrote that a SYN was refused.
    static constexpr std::chrono::seconds RefusedLogInterval { 10 };
    std::chrono::steady_clock::time_point _refusedLogged;

    // _udpQueue must be declared after _condition so it is destroyed first:
    // its internal threads call _condition.notify_all() via OnOutgoingPackets(),
    // so they must stop before _condition is destroyed.
    // _sendContextThread/_recvContextThread must be destroyed before _udpQueue
    // because SendThread/RecvThread use _udpQueue.
    UDPQueue _udpQueue;

    std::jthread _sendContextThread;
    std::jthread _recvContextThread;

    IPacket::List OnReceive(IPacket::Ptr&& packet);
    // The connection the packet is for, unless it needs more than to be passed on.
    [[nodiscard]] Connection::Ptr FindReceiver(const IPacket& packet);
    [[nodiscard]] static bool IsFor(const IPacket& packet, const ConnectionKey& key);
    // Whether whoever sent the SYN has a key, if one is needed.
    [[nodiscard]] bool IsGenuineSyn(const IPacket& packet, const Handshake::Message& hello);
    // For the first connection with the address `packet` came from: its connection
    // ID cannot be trusted. One from another address is not counted.
    void CountDropped(const IPacket& packet);

    static void SendThread(std::stop_token stop, FastTransportContext& context);
    static void RecvThread(std::stop_token stop, FastTransportContext& context);

    void ConnectionsRun(std::stop_token stop);
    void SendQueueStep(std::stop_token stop);
    // The receiver.
    void Receive();
    void CheckRecvQueue();

    void RemoveRecvClosedConnections();
    void RemoveSendClosedConnections();

    IPacket::List GetConnectionsFreeRecvPackets();

    static ConnectionID GenerateID();
    // Send thread: the UDPQueue has sent them.
    void GiveBackSent(std::uint32_t sender, OutgoingPacket::List&& packets);

    // Tells the sender of `packet` that its connection is unknown here: this
    // program was started anew.
    void RequestReset(const IPacket& packet);
    void RequestReset(const ConnectionAddr& address, ConnectionID peer, ConnectionID connection);
    [[nodiscard]] OutgoingPacket::List MakeResets();
};
} // namespace FastTransport::Protocol
