#include "SendThreadQueue.hpp"

#include <Tracy.hpp>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <stop_token>
#include <system_error>
#include <utility>

#ifndef __linux__
#include "ConnectionAddr.hpp"
#include "IPacket.hpp"
#endif

#include "Logger.hpp"
#include "OutgoingPacket.hpp"
#include "Socket.hpp"
#include "ThreadName.hpp"
#include "UDPQueue.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {
SendThreadQueue::SendThreadQueue()
    : _pauseTime(1)
{
}

namespace {

    OutgoingPacket::List GetOutgoingPacketsToSend(std::stop_token stop, LockedList<OutgoingPacket>& sendQueue, size_t size)
    {
        OutgoingPacket::List outgoingPackets;
        {
            if (!sendQueue.Wait(stop)) {
                return outgoingPackets;
            }

            outgoingPackets.splice(sendQueue.LockedTryGenerate(size));
        }
        return outgoingPackets;
    }
} // namespace

void SendThreadQueue::WriteThread(std::stop_token stop, UDPQueue& udpQueue, SendThreadQueue& /*sendThreadQueue*/, const Socket& socket, size_t index)
{
    SetThreadName("WriteThread");
    ZoneScopedN("UDPQueue::WriteThread");

    OutgoingPacket::List sendQueue;

    while (!stop.stop_requested()) {
        if (sendQueue.empty()) {
            ZoneScopedN("GetOutgoingPacketsToSend");
            sendQueue = GetOutgoingPacketsToSend(stop, udpQueue._sendQueue, udpQueue._sendQueueSizePerThread);
            continue;
        }

#ifdef __linux__
        OutgoingPacket::List list;
        sendQueue.swap(list);
        while (!list.empty() && !stop.stop_requested()) {
            if (!socket.WaitWrite()) {
                continue;
            }

            auto packets = list.TryGenerate(Socket::UDPMaxSegments);
            for (auto& packet : packets) {
                ZoneScopedN("SendQueueLoop");
                packet.SetSendTime(clock::now());
            }
            const auto result = socket.SendMsg(packets, index);
            if (result.error != 0) {
                if (udpQueue._sendErrors.OnError(clock::now())) {
                    LOGGER() << "cannot send: " << std::generic_category().message(result.error) << " (packets of up to " << socket.GetPacketSize() << " bytes), the packets will be sent again";
                }
            } else if (udpQueue._sendErrors.OnSent(clock::now())) {
                LOGGER() << "sending works again";
            }
            // Those that were not sent too: they count as lost on the way, and
            // the timeout sends them again.
            sendQueue.splice(std::move(packets));
        }
        // Not empty if the thread is to stop.
        sendQueue.splice(std::move(list));
#else
        for (auto& packet : sendQueue) {
            ZoneScopedN("SendQueueLoop");
            packet.SetSendTime(clock::now());
            const auto datagram = GetDatagram(*packet.GetPacket());
            std::vector<std::byte> data(datagram.header.begin(), datagram.header.end());
            data.insert(data.end(), datagram.payload.begin(), datagram.payload.end());
            ConnectionAddr sockaddr = packet.GetPacket()->GetDstAddr();
            sockaddr.SetPort(sockaddr.GetPort() + index);

            if (!socket.WaitWrite()) {
                break;
            }

            while (true) {
                ZoneScopedN("SendPacket");
                const int result = socket.SendTo(data, sockaddr);
                // WSAEWOULDBLOCK
                if (result == data.size()) {
                    break;
                }
            }
        }
#endif

        if (!sendQueue.empty()) {
            ZoneScopedN("SendQueueEmpty");
            OutgoingPacket::List queue;
            queue.swap(sendQueue);
            udpQueue._sendFreeQueue.LockedSplice(std::move(queue));
            udpQueue._sendFreeQueue.NotifyAll();
            udpQueue.NotifyOutgoingPacketsSubscribers();
        }
    }
}
} // namespace FastTransport::Protocol
