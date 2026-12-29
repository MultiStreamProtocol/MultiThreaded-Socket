#pragma once

#include <cstddef>
#include <functional>
#include <stop_token>
#include <thread>
#include <vector>

#include "ConnectionAddr.hpp"
#include "IPacket.hpp"
#include "LockedList.hpp"
#include "OutgoingPacket.hpp"
#include "SendErrors.hpp"

namespace FastTransport::Protocol {
class RecvThreadQueue;
class SendThreadQueue;
} // namespace FastTransport::Protocol

namespace FastTransport::Protocol {

using FastTransport::Containers::LockedList;

class Socket;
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

    IPacket::List Recv(std::stop_token stop, IPacket::List&& freeBuffers);
    OutgoingPacket::List Send(std::stop_token stop, OutgoingPacket::List&& data);

    [[nodiscard]] size_t GetRecvQueueSizePerThread() const;
    [[nodiscard]] size_t GetThreadCount() const;

    static IPacket::List CreateBuffers(std::size_t count, std::size_t payloadSize);

    void Subscribe(UDPQueueEvents& events);

private:
    ConnectionAddr _address;
    std::size_t _payloadSize;

    LockedList<OutgoingPacket> _sendQueue;
    LockedList<IPacket::Ptr> _recvQueue;

    LockedList<OutgoingPacket> _sendFreeQueue;
    LockedList<IPacket::Ptr> _recvFreeQueue;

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

    void NotifyOutgoingPacketsSubscribers();
};
} // namespace FastTransport::Protocol
