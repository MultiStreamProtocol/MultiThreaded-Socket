#pragma once

#include <cstddef>
#include <utility>

#include "IConnection.hpp"
#include "IPacket.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {

// The packets an application gives to its connection. Packets are created only
// at start and live until the end: create the pools before Accept or Connect.
//
// `send` bounds the data on its way: 30000 packets are 39 MB, enough for 1 Gbit/s
// at a round trip of 300 ms. `recv` bounds what the application holds plus what
// arrived out of order, so it should exceed the `send` of the other side.
class PacketPools {
public:
    static constexpr std::size_t DefaultRecv = 40000;
    static constexpr std::size_t DefaultSend = 30000;

    PacketPools()
        : PacketPools(DefaultRecv, DefaultSend)
    {
    }

    PacketPools(std::size_t recv, std::size_t send)
        : _recv(UDPQueue::CreateBuffers(recv))
        , _send(UDPQueue::CreateBuffers(send))
    {
    }

    void GiveTo(IConnection& connection)
    {
        connection.AddFreeRecvPackets(std::move(_recv));
        connection.AddFreeSendPackets(std::move(_send));
    }

private:
    IPacket::List _recv;
    IPacket::List _send;
};

} // namespace FastTransport::Protocol
