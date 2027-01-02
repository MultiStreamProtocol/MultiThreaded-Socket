#include "UDPQueue.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <array>
#include <cstddef>
#include <functional>
#include <memory>
#include <span>
#include <stop_token>
#include <utility>
#include <vector>

#include "ConnectionAddr.hpp"
#include "IPacket.hpp"
#include "Logger.hpp"
#include "OutgoingPacket.hpp"
#include "Packet.hpp"
#include "PayloadSize.hpp"
#include "RecvThreadQueue.hpp"
#include "SendThreadQueue.hpp"
#include "Socket.hpp"
#include "ThreadName.hpp"
#include "UDPQueueEvents.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {

namespace {

    // How many messages a ReadThread takes free packets for at once. More would lie unused
    // for long, while others that were just used are still in the CPU's cache.
    constexpr std::size_t RecvRefill = 4;

    // Up to so many bytes the thread that has packets to send does it itself: to wake another
    // costs more. Acknowledgements and requests are far smaller. A packet of data of 8 KB fits,
    // but more would keep that thread from its other work.
    constexpr std::size_t SendNowBytes = 16UL * 1024;

    struct Page {
        std::array<std::byte, PageSize> bytes;
    } __attribute__((aligned(PageSize)));

} // namespace
UDPQueue::UDPQueue(const ConnectionAddr& address, std::size_t payloadSize, int threadCount, int sendQueueSizePerThread, int recvQueueSizePerThread)
    : _address(address)
    , _payloadSize(payloadSize)
    , _threadCount(threadCount)
    , _sendQueueSizePerThread(sendQueueSizePerThread)
    , _recvQueueSizePerThread(recvQueueSizePerThread)
{
}

UDPQueue::~UDPQueue() = default;

void UDPQueue::Init()
{
    ConnectionAddr threadAddress = _address;
    for (size_t i = 0; i < _threadCount; i++) {
        threadAddress.SetPort(_address.GetPort() + i);
        _sockets.emplace_back(std::make_shared<Socket>(threadAddress, GetPacketSize(_payloadSize), Socket::DefaultBufferSize));
    }

    std::ranges::for_each(_sockets, [](std::shared_ptr<Socket>& socket) {
        socket->Init();
    });

#ifdef __linux__
    // All sockets ask for the same size under the same limits: one speaks for all.
    if (!_sockets.empty()) {
        const auto warning = _sockets.front()->GetBufferWarning();
        if (warning.has_value()) {
            LOGGER() << *warning;
        }
    }
    _socketsReady = true;
#endif

    for (size_t i = 0; i < _threadCount; i++) {
        _sendThreadQueues.push_back(std::make_shared<SendThreadQueue>());
        _writeThreads.emplace_back(SendThreadQueue::WriteThread, std::ref(*this), std::ref(*_sendThreadQueues.back()), std::ref(*_sockets[i]), i);
    }

    for (size_t i = 0; i < _threadCount; i++) {
        _recvThreadQueues.push_back(std::make_shared<RecvThreadQueue>());
        _readThreads.emplace_back(ReadThread, std::ref(*this), std::ref(*_recvThreadQueues.back()), std::ref(*_sockets[i]), i);
    }
}

IPacket::List UDPQueue::Recv(std::stop_token stop, IPacket::List&& freeBuffers)
{
    AddFreeBuffers(std::move(freeBuffers));
    {
        ZoneScopedN("UDPQueue::Recv::WaitFor");
        _recvQueue.WaitFor(stop);
    }
    return TakeReceived();
}

IPacket::List UDPQueue::TakeReceived()
{
    IPacket::List result;
    _recvQueue.LockedSwap(result);
    return result;
}

bool UDPQueue::HasReceived() const
{
    return !_recvQueue.LockedEmpty();
}

void UDPQueue::AddFreeBuffers(IPacket::List&& freeBuffers)
{
    if (!freeBuffers.empty()) {
        _recvFreeQueue.LockedSpliceFront(std::move(freeBuffers));
        _recvFreeQueue.NotifyAll();
    }
}

OutgoingPacket::List UDPQueue::Send(std::stop_token /*stop*/, OutgoingPacket::List&& data)
{
    OutgoingPacket::List result;
#ifdef __linux__
    if (!data.empty() && TrySendNow(data)) {
        result.splice(std::move(data));
        data = OutgoingPacket::List();
    }
#endif

    if (!data.empty()) {
        // Only as many threads as these packets need. Most often one takes them all, and to
        // wake the others for nothing cost more than to send.
        const std::size_t threads = (data.size() + _sendQueueSizePerThread - 1) / _sendQueueSizePerThread;
        _sendQueue.LockedSplice(std::move(data));
        _sendQueue.Notify(std::min(threads, _threadCount));
    }

    {
        OutgoingPacket::List sentBefore;
        _sendFreeQueue.LockedSwap(sentBefore);
        result.splice(std::move(sentBefore));
    }

    return result;
}

#ifdef __linux__
void UDPQueue::CheckDrops(std::chrono::steady_clock::time_point now)
{
    if (!_socketsReady || !_drops.IsDue(now)) {
        return;
    }
    for (std::size_t i = 0; i < _sockets.size(); i++) {
        _drops.Note(i, _sockets[i]->GetDroppedPackets());
    }
    if (const auto line = _drops.Take(now); line.has_value()) {
        LOGGER() << *line;
    }
}

bool UDPQueue::TrySendNow(OutgoingPacket::List& packets)
{
    std::size_t bytes = 0;
    for (const auto& packet : packets) {
        const auto datagram = GetDatagram(*packet.GetPacket());
        bytes += datagram.header.size() + datagram.payload.size();
        if (bytes > SendNowBytes) {
            return false;
        }
    }

    // In turn, as with the write threads: a network may limit what goes between two ports.
    const std::size_t index = _nextSocket;
    if (!_sockets[index]->WaitWrite(0us)) {
        return false;
    }
    _nextSocket = (index + 1) % _sockets.size();
    SendOn(*_sockets[index], index, packets, _sendBuffers);
    return true;
}

void UDPQueue::SendOn(const Socket& socket, std::size_t index, OutgoingPacket::List& packets, Socket::SendBuffers& buffers)
{
    using clock = std::chrono::steady_clock;
    for (auto& packet : packets) {
        packet.SetSendTime(clock::now());
    }
    const auto result = socket.SendMsg(packets, index, buffers);
    if (result.error != 0) {
        if (_sendErrors.OnError(clock::now())) {
            LOGGER() << "cannot send: " << std::generic_category().message(result.error) << " (packets of up to " << socket.GetPacketSize() << " bytes), the packets will be sent again";
        }
    } else if (_sendErrors.OnSent(clock::now())) {
        LOGGER() << "sending works again";
    }
}
#endif

IPacket::List UDPQueue::CreateBuffers(std::size_t count, std::size_t payloadSize)
{
    IPacket::List buffers;
    if (HoldsWholePages(payloadSize)) {
        // One after another in memory of all these packets: apart, each would need a page more.
        const std::size_t pages = payloadSize / PageSize;
        const auto memory = std::make_shared<std::vector<Page>>(count * pages);
        for (std::size_t i = 0; i < count; i++) {
            buffers.push_back(std::make_unique<Packet>(memory, std::as_writable_bytes(std::span(*memory).subspan(i * pages, pages))));
        }
        return buffers;
    }
    for (size_t i = 0; i < count; i++) {
        buffers.push_back(std::make_unique<Packet>(GetPacketSize(payloadSize)));
    }

    return buffers;
}

void UDPQueue::Subscribe(UDPQueueEvents& events)
{
    _eventSubscribers.emplace_back(events);
}

void UDPQueue::ReadThread(std::stop_token stop, UDPQueue& udpQueue, RecvThreadQueue& recvThreadQueue, const Socket& socket, size_t index)
{
    SetThreadName("ReadThread");
    ZoneScopedN("UDPQueue::ReadThread");

    IPacket::List recvQueue;

    while (!stop.stop_requested()) {

        if (recvQueue.size() < socket.GetMaxSegments()) {
            ZoneScopedN("RecvQueueEmpty");

            if (!udpQueue._recvFreeQueue.Wait(stop)) {
                continue;
            }

            recvQueue.splice(udpQueue._recvFreeQueue.LockedTryGenerate(std::min(udpQueue._recvQueueSizePerThread, RecvRefill * socket.GetMaxSegments())));
            continue;
        }

#ifdef __linux__
        // It waits for the first one.
        IPacket::List freePackets = socket.RecvMsg(recvQueue, index);
        {
            ZoneScopedN("ReadThread::SpliceToThreadQueue");
            recvThreadQueue._recvThreadQueue.splice(std::move(recvQueue));
        }
        recvQueue = std::move(freePackets);
#else
        if (!socket.WaitRead()) {
            continue;
        }

        for (auto it = recvQueue.begin(); it != recvQueue.end();) {
            ZoneScopedN("RecvQueueLoop");
            IPacket::Ptr& packet = *it;
            ConnectionAddr connectionAddr;
            std::vector<std::byte> datagram(socket.GetPacketSize());
            const int result = socket.RecvFrom(datagram, connectionAddr);
            // WSAEWOULDBLOCK
            if (result <= 0) {
                break;
            }

            connectionAddr.SetPort(connectionAddr.GetPort() - index);
            packet->SetAddr(connectionAddr);
            packet->SetDatagram(std::span(datagram).first(static_cast<std::size_t>(result)));

            IPacket::List::Iterator temp = it;
            recvThreadQueue._recvThreadQueue.push_back(std::move(*temp));
            it = recvQueue.erase(temp);
        }

#endif

        if (!recvThreadQueue._recvThreadQueue.empty()) {
            ZoneScopedN("ReadThread::LockedSpliceToRecvQueue");
            IPacket::List queue;
            queue.swap(recvThreadQueue._recvThreadQueue);
            udpQueue._recvQueue.LockedSplice(std::move(queue));
            udpQueue._recvQueue.NotifyAll();
            for (const auto& subscriber : udpQueue._eventSubscribers) {
                subscriber.get().OnIncomingPackets();
            }
        }
    }
}

void UDPQueue::NotifyOutgoingPacketsSubscribers()
{
    for (const auto& subscriber : _eventSubscribers) {
        subscriber.get().OnOutgoingPackets();
    }
}
} // namespace FastTransport::Protocol
