#include "PayloadParts.hpp"

#include <algorithm>
#include <cstddef>

#include "IPacket.hpp"

namespace FastTransport::Protocol {

PayloadParts::PayloadParts(const IPacket::List& packets, std::size_t offset, std::size_t size)
{
    for (const auto& packet : packets) {
        if (_size == size) {
            break;
        }
        const Part payload = packet->GetPayload();
        const std::size_t begin = std::min(offset, payload.size());
        offset -= begin;
        Add(payload.subspan(begin, std::min(payload.size() - begin, size - _size)));
    }
}

void PayloadParts::Add(Part part)
{
    if (!part.empty()) {
        _parts.push_back(part);
        _size += part.size();
    }
}

PayloadParts PayloadParts::Sub(std::size_t offset, std::size_t size) const
{
    PayloadParts result;
    for (const Part part : _parts) {
        if (result._size == size) {
            break;
        }
        const std::size_t begin = std::min(offset, part.size());
        offset -= begin;
        result.Add(part.subspan(begin, std::min(part.size() - begin, size - result._size)));
    }
    return result;
}

} // namespace FastTransport::Protocol
