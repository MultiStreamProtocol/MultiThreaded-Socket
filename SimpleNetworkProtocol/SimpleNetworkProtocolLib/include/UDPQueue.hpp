#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <stop_token>
#include <thread>
#include <vector>

#include "ConnectionAddr.hpp"
#include "FreePackets.hpp"
#include "IPacket.hpp"
#include "LockedList.hpp"
#include "OutgoingPacket.hpp"
#include "ReceiveDrops.hpp"
#include "SendErrors.hpp"
#include "Socket.hpp"

namespace FastTransport::Protocol {
class RecvThreadQueue;
class SendThreadQueue;
} // namespace FastTransport::Protocol

namespace FastTransport::Protocol {

using FastTransport::Containers::LockedList;

class UDPQueueEvents;

class UDPQueue {
    friend SendThreadQueue;

public:
    UDPQueue(const ConnectionAddr& address, std::size_t payloadSize, int threadCount, int sendQueueSizePerThreadCount, int recvQueueSizePerThreadCount);
    UDPQueue(const UDPQueue&) = delete;
    UDPQueue(UDPQueue&&) = delete;
    UDPQueue& operator=(const UDPQueue&) = delete;
    UDPQueue& operator=(UDPQueue&&) = delete;
    ~UDPQueue();
    void Init();

    // Waits for received packets, for one that does not subscribe.
    IPacket::List Recv(std::stop_token stop, IPacket::List&& freeBuffers);
    // Any thread: what was received, in this order.
    [[nodiscard]] IPacket::List TakeReceived();
    [[nodiscard]] bool HasReceived() const;
    // Any thread: to receive with.
    void AddFreeBuffers(IPacket::List&& freeBuffers);
    // One thread, now and then (FreePackets::ReleaseUnused).
    void ReleaseUnused(std::chrono::steady_clock::time_point now) { _recvFreeQueue.ReleaseUnused(now); }
    // One thread. Few bytes are sent at once, the rest by the write threads. Returns
    // packets that were sent, those of now or of before.
    OutgoingPacket::List Send(std::stop_token stop, OutgoingPacket::List&& data);

    static IPacket::List CreateBuffers(std::size_t count, std::size_t payloadSize);

    void Subscribe(UDPQueueEvents& events);

#ifdef __linux__
    // One thread, now and then: logs if the kernel dropped packets because this program
    // did not take them in time. Costs the threads of the sockets nothing.
    void CheckDrops(std::chrono::steady_clock::time_point now);
#endif

private:
#ifdef __linux__
    // Of Send.
    Socket::SendBuffers _sendBuffers;
#endif
    ConnectionAddr _address;
    std::size_t _payloadSize;

    LockedList<OutgoingPacket> _sendQueue;
    LockedList<IPacket::Ptr> _recvQueue;

    LockedList<OutgoingPacket> _sendFreeQueue;
    FreePackets _recvFreeQueue;

    static void ReadThread(std::stop_token stop, UDPQueue& udpQueue, RecvThreadQueue& recvThreadQueue, const Socket& socket, size_t index);

    std::vector<std::shared_ptr<RecvThreadQueue>> _recvThreadQueues;
    std::vector<std::shared_ptr<SendThreadQueue>> _sendThreadQueues;

    size_t _threadCount;

    size_t _sendQueueSizePerThread;
    size_t _recvQueueSizePerThread;

    std::vector<std::shared_ptr<Socket>> _sockets;

    std::vector<std::reference_wrapper<UDPQueueEvents>> _eventSubscribers;
    // Before the threads that use it, so that it is destroyed after them.
    SendErrors _sendErrors;
    std::vector<std::jthread> _writeThreads;
    std::vector<std::jthread> _readThreads;

#ifdef __linux__
    // CheckDrops may be called while Init still makes the sockets.
    std::atomic<bool> _socketsReady { false };
    ReceiveDrops _drops; // of CheckDrops
    std::size_t _nextSocket {};

    // Any thread. Notes the time in the packets, and logs when errors begin and end.
    void SendOn(const Socket& socket, std::size_t index, OutgoingPacket::List& packets, Socket::SendBuffers& buffers);
    // False if they are too many bytes, or the socket has no room.
    [[nodiscard]] bool TrySendNow(OutgoingPacket::List& packets);
#endif
    void NotifyOutgoingPacketsSubscribers();
};
} // namespace FastTransport::Protocol
