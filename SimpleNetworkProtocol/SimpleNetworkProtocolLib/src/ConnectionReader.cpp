#include "ConnectionReader.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstring>
#include <stop_token>
#include <utility>

#include "IConnection.hpp"
#include "IPacket.hpp"

namespace FastTransport::Protocol {

ConnectionReader::ConnectionReader(std::stop_token stop, IConnection::Ptr connection)
    : _connection(std::move(connection))
    , _stop(std::move(stop))
{
}

ConnectionReader& ConnectionReader::read(void* data, std::size_t size)
{
    if (_stop.stop_requested()) {
        return *this;
    }

    if (_packet == _packets.end()) {
        IPacket::List packets = _connection->Recv(_stop, std::move(_freePackets));
        _packets.splice(std::move(packets));
        _packet = _packets.begin();
    }

    if (_offset == GetPacket().GetPayload().size()) {
        const IPacket::Ptr& nextPacket = GetNextPacket(_stop);
        if (!nextPacket) {
            _error = true;
            return *this;
        }
    }

    auto dest = std::span(static_cast<std::byte*>(data), size);
    while (!dest.empty()) {
        const auto readSize = std::min(dest.size(), GetPacket().GetPayload().size() - _offset);
        std::memcpy(dest.data(), GetPacket().GetPayload().subspan(_offset).data(), readSize);
        _offset += readSize;
        dest = dest.subspan(readSize);
    }
    return *this;
}

IPacket& ConnectionReader::GetPacket()
{
    return **_packet;
}

IPacket::Ptr& ConnectionReader::GetNextPacket(std::stop_token stop)
{
    if (stop.stop_requested()) {
        static IPacket::Ptr null;
        return null;
    }

    const auto previouseIterator = _packet;
    _packet++;
    if (_packet == _packets.end()) {
        IPacket::List packets = _connection->Recv(stop, std::move(_freePackets));
        if (packets.empty()) {
            static IPacket::Ptr null;
            return null;
        }
        _packets.splice(std::move(packets));
        _packet = previouseIterator;
        _packet++;
    }

    _offset = 0;
    assert(_packet != _packets.end());
    return *_packet;
}

/*void ConnectionReader::RecvThread(std::stop_token stop, ConnectionReader& reader, IConnection& connection)
{
    while (!stop.stop_requested()) {
        IPacket::List freePackets;
        reader._freePackets.LockedSwap(freePackets);
        IPacket::List packets = connection.Recv(stop, std::move(freePackets));
        reader._packetsToReceive.LockedSplice(std::move(packets));
    }
}*/

} // namespace FastTransport::Protocol
