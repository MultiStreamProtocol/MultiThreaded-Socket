#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <utility>

#include "IConnection.hpp"
#include "IPacket.hpp"
#include "PayloadSize.hpp"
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
    // With packets of DefaultPayloadSize.
    static constexpr std::size_t DefaultRecv = 40000;
    static constexpr std::size_t DefaultSend = 30000;

    // What the programs take for data on its way (--network-memory). A link holds its
    // speed times the round trip, and with loss two or three times that is on its way:
    // the packets after a lost one wait until it was sent again.
    static constexpr std::uint64_t DefaultMemory = 512ULL * 1024 * 1024;
    static constexpr std::uint64_t LeastMemory = 32ULL * 1024 * 1024;
    // With a key, what is on its way is in the packets for sealed messages. These are for
    // what was opened of it: a message goes on at once, but a server holds the changes an
    // fsync hurries (RequestLog::MaxHurriedBytes) until that comes, and it must have
    // room for the largest message besides, or the fsync would never arrive.
    static constexpr std::uint64_t MostOpenedMemory = 64ULL * 1024 * 1024;
    [[nodiscard]] static constexpr std::uint64_t GetOpenedMemory(std::uint64_t networkMemory) { return std::min(networkMemory, MostOpenedMemory); }
    // Such as 256M or 1G. Nothing if it is no size or out of range.
    [[nodiscard]] static std::optional<std::uint64_t> ParseMemory(std::string_view value);

    // For the same amount of data, whatever a packet carries.
    explicit PacketPools(std::size_t payloadSize)
        : PacketPools(ScalePackets(DefaultRecv, payloadSize), ScalePackets(DefaultSend, payloadSize), payloadSize)
    {
    }

    PacketPools(std::size_t recv, std::size_t send, std::size_t payloadSize)
        : _recv(UDPQueue::CreateBuffers(recv, payloadSize))
        , _send(UDPQueue::CreateBuffers(send, payloadSize))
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
