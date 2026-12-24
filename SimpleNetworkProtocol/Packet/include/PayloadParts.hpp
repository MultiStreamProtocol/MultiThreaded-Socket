#pragma once

#include <cstddef>
#include <span>
#include <vector>

#include "IPacket.hpp"

namespace FastTransport::Protocol {

// Bytes that lie in the payloads of several packets, one after the other. It
// does not own them.
class PayloadParts {
public:
    using Part = std::span<const std::byte>;

    PayloadParts() = default;
    // `size` bytes, the first of them at `offset` of the first packet's payload.
    // Fewer if the packets end before.
    PayloadParts(const IPacket::List& packets, std::size_t offset, std::size_t size);

    void Add(Part part);
    [[nodiscard]] std::size_t Size() const noexcept { return _size; }
    [[nodiscard]] const std::vector<Part>& Get() const noexcept { return _parts; }
    // Of these bytes, `size` at `offset`.
    [[nodiscard]] PayloadParts Sub(std::size_t offset, std::size_t size) const;

private:
    std::vector<Part> _parts;
    std::size_t _size = 0;
};

} // namespace FastTransport::Protocol
