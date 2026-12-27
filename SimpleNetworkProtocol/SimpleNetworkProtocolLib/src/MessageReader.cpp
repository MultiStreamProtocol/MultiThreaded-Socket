#include "MessageReader.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <utility>

#include "IPacket.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::Protocol {

MessageReader::MessageReader(IPacket::List&& packets)
    : _packets(std::move(packets))
    , _packet(_packets.begin())
    , _ahead(_packets.size())
{
    if (_ahead == 0 || GetPacket().GetPayload().size() < MessageWriter::HeaderSize) {
        Fail();
        return;
    }
    std::memcpy(&_id, GetPacket().GetPayload().subspan(sizeof(std::uint32_t)).data(), sizeof(_id));
}

MessageReader& MessageReader::read(void* data, std::size_t size)
{
    if (size == 0) {
        return *this;
    }
    if (_ahead != 0) {
        const auto left = GetPacket().GetPayload().subspan(_offset);
        if (size <= left.size()) {
            std::memcpy(data, left.data(), size);
            _offset += size;
            return *this;
        }
    }
    ReadAcrossPackets(data, size);
    return *this;
}

void MessageReader::ReadAcrossPackets(void* data, std::size_t size)
{
    const auto whole = std::span(static_cast<std::byte*>(data), size);
    auto dest = whole;
    while (_ahead != 0) {
        const auto left = GetPacket().GetPayload().subspan(_offset);
        const auto part = left.first(std::min(dest.size(), left.size()));
        std::ranges::copy(part, dest.begin());
        _offset += part.size();
        dest = dest.subspan(part.size());
        if (dest.empty()) {
            return;
        }
        if (_ahead == 1) {
            break;
        }
        GoToNextPacket();
    }
    std::ranges::fill(whole, std::byte { 0 });
    Fail();
}

PayloadParts MessageReader::ReadParts()
{
    std::uint64_t size = 0;
    operator>>(size);
    PayloadParts parts;
    while (_ahead != 0) {
        const auto payload = GetPacket().GetPayload().subspan(_offset);
        const auto part = payload.first(std::min<std::size_t>(payload.size(), size - parts.Size()));
        parts.Add(part);
        _offset += part.size();
        if (parts.Size() == size) {
            break;
        }
        if (_ahead == 1) {
            Fail();
            break;
        }
        GoToNextPacket();
    }
    return parts;
}

MessageReader& MessageReader::operator>>(IPacket::List& packets) // NOLINT(fuchsia-overloaded-operator)
{
    std::size_t size = 0;
    operator>>(size);
    if (_ahead == 0) {
        return *this;
    }
    const std::size_t following = _ahead - 1;
    if (size > following) {
        Fail();
        return *this;
    }
    if (size != 0) {
        auto start = _packet;
        ++start;
        auto end = _packets.end();
        if (size != following) {
            end = start;
            for (std::size_t i = 0; i < size; i++) {
                ++end;
            }
        }
        packets.splice(_packets, start, end);
        _ahead -= size;
    }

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
    _ahead = 0;
    return std::move(_packets);
}

IPacket::List MessageReader::GetFreePackets()
{
    IPacket::List freePackets;
    if (!_packets.empty()) {
        freePackets.splice(_packets, _packets.begin(), _packet);
    }
    return freePackets;
}

IPacket& MessageReader::GetPacket()
{
    return **_packet;
}

void MessageReader::GoToNextPacket()
{
    ++_packet;
    --_ahead;
    _offset = 0;
}

bool MessageReader::CheckLeft(std::uint64_t count, std::size_t elementSize)
{
    if (count == 0) {
        return true;
    }
    if (_ahead != 0 && count <= std::numeric_limits<std::size_t>::max() / elementSize) {
        const std::size_t needed = count * elementSize;
        std::size_t left = GetPacket().GetPayload().size() - _offset;
        auto packet = _packet;
        for (std::size_t following = _ahead - 1; left < needed && following != 0; --following) {
            ++packet;
            left += (*packet)->GetPayload().size();
        }
        if (left >= needed) {
            return true;
        }
    }
    Fail();
    return false;
}

void MessageReader::Fail() noexcept
{
    _bad = true;
    _ahead = 0;
}

} // namespace FastTransport::Protocol
