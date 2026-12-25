#include "MessageReader.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

#include "IPacket.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::Protocol {

MessageReader::MessageReader(IPacket::List&& packets)
    : _packets(std::move(packets))
    , _packet(_packets.begin())
{
    assert(_packet != _packets.end());
    assert((*_packet)->GetPayload().size() >= _offset);
    std::memcpy(&_id, (*_packet)->GetPayload().subspan(sizeof(std::uint32_t)).data(), sizeof(_id));
}

MessageReader& MessageReader::read(void* data, std::size_t size)
{
    auto dest = std::span(static_cast<std::byte*>(data), size);
    while (!dest.empty()) {
        // A pointer, not a reference: assigning GetNextPacket() to a
        // reference would copy-assign the packet object instead of moving on.
        IPacket* packet = &GetPacket();
        if (_offset == packet->GetPayload().size()) {
            packet = &GetNextPacket();
        }

        const auto readSize = std::min(dest.size(), packet->GetPayload().size() - _offset);
        std::memcpy(dest.data(), packet->GetPayload().subspan(_offset).data(), readSize);
        _offset += readSize;
        dest = dest.subspan(readSize);
    }
    return *this;
}

PayloadParts MessageReader::ReadParts()
{
    std::uint64_t size = 0;
    operator>>(size);
    PayloadParts parts;
    while (true) {
        const auto payload = GetPacket().GetPayload().subspan(_offset);
        const auto part = payload.first(std::min<std::size_t>(payload.size(), size - parts.Size()));
        parts.Add(part);
        _offset += part.size();
        auto next = _packet;
        if (parts.Size() == size || ++next == _packets.end()) {
            return parts;
        }
        (void)GetNextPacket();
    }
}

MessageReader& MessageReader::operator>>(IPacket::List& packets) // NOLINT(fuchsia-overloaded-operator)
{
    std::size_t size = 0;
    operator>>(size);
    auto start = _packet;
    start++;
    auto end = start;
    for (std::size_t i = 0; i < size; i++) {
        if (end == _packets.end()) {
            break;
        }
        end++;
    }
    packets.splice(_packets, start, end);

    _offset = GetPacket().GetPayload().size();

    return *this;
}

MessageReader& MessageReader::operator>>(std::filesystem::path& path) // NOLINT(fuchsia-overloaded-operator)
{
    std::u8string string;
    operator>>(string);
    path = string;
    return *this;
}

IPacket::List MessageReader::GetPackets()
{
    return std::move(_packets);
}

IPacket::List MessageReader::GetFreePackets()
{
    IPacket::List freePackets;
    freePackets.splice(_packets, _packets.begin(), _packet);
    return freePackets;
}

IPacket& MessageReader::GetPacket()
{
    return **_packet;
}

IPacket& MessageReader::GetNextPacket()
{
    _packet++;
    assert(_packet != _packets.end());
    _offset = 0;

    return **_packet;
}

} // namespace FastTransport::Protocol
