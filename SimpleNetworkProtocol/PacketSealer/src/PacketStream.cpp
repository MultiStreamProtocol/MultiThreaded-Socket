#include "PacketStream.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <span>
#include <utility>

#include "IPacket.hpp"

namespace FastTransport::Protocol {

std::span<const std::byte> PartsReader::GetNext() const
{
    return _parts.empty() ? std::span<const std::byte> {} : _parts.front().subspan(_offset);
}

void PartsReader::Skip(std::size_t size)
{
    assert(size <= _left);
    _left -= size;
    while (size != 0) {
        const std::size_t skipped = std::min(size, GetNext().size());
        _offset += skipped;
        size -= skipped;
        if (_offset == _parts.front().size()) {
            _parts = _parts.subspan(1);
            _offset = 0;
        }
    }
}

bool PartsReader::Read(std::span<std::byte> bytes)
{
    if (bytes.size() > _left) {
        return false;
    }
    while (!bytes.empty()) {
        const auto next = GetNext();
        const auto part = next.first(std::min(next.size(), bytes.size()));
        std::ranges::copy(part, bytes.begin());
        bytes = bytes.subspan(part.size());
        Skip(part.size());
    }
    return true;
}

PacketFiller::PacketFiller(IPacket::List&& packets, std::size_t reserved)
    : _packets(std::move(packets))
    , _packet(_packets.begin())
    , _offset(reserved)
{
    assert(!_packets.empty() && reserved <= _packets.front()->GetCapacity());
}

std::span<std::byte> PacketFiller::GetNext()
{
    if (_offset == (*_packet)->GetCapacity()) {
        GoToNextPacket();
    }
    return (*_packet)->GetPayloadBuffer().subspan(_offset);
}

void PacketFiller::GoToNextPacket()
{
    (*_packet)->SetPayloadSize(_offset);
    ++_packet;
    assert(_packet != _packets.end());
    ++_used;
    _offset = 0;
}

void PacketFiller::EndPacket()
{
    if (_offset == (*_packet)->GetCapacity()) {
        // That one is full: an empty one ends.
        GoToNextPacket();
    }
    GoToNextPacket();
}

void PacketFiller::Write(std::span<const std::byte> bytes)
{
    while (!bytes.empty()) {
        const auto next = GetNext();
        const auto part = bytes.first(std::min(bytes.size(), next.size()));
        std::ranges::copy(part, next.begin());
        Advance(part.size());
        bytes = bytes.subspan(part.size());
    }
}

IPacket::List PacketFiller::Finish(IPacket::List& free)
{
    (*_packet)->SetPayloadSize(_offset);
    auto used = _packets.TryGenerate(_used);
    _packets.splice(std::move(free));
    free = std::move(_packets);
    return used;
}

} // namespace FastTransport::Protocol
