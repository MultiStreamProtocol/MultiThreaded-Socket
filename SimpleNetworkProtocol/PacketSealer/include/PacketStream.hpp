#pragma once

#include <cstddef>
#include <span>

#include "IPacket.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::Protocol {

// Reads bytes that lie in several parts. The parts have to outlive it.
class PartsReader {
public:
    explicit PartsReader(const PayloadParts& parts)
        : _parts(parts.Get())
        , _left(parts.Size())
    {
    }

    [[nodiscard]] std::size_t GetLeft() const noexcept { return _left; }
    // The next bytes that lie in a row; empty only at the end.
    [[nodiscard]] std::span<const std::byte> GetNext() const;
    // At most GetLeft.
    void Skip(std::size_t size);
    // False if there are fewer, and then it has read nothing.
    [[nodiscard]] bool Read(std::span<std::byte> bytes);

private:
    std::span<const PayloadParts::Part> _parts;
    std::size_t _offset = 0;
    std::size_t _left;
};

// Fills packets one after another. They must be enough for all that is written.
class PacketFiller {
public:
    // The first `reserved` bytes of the first packet are left to the caller.
    PacketFiller(IPacket::List&& packets, std::size_t reserved);

    // The free bytes that lie in a row at the end of the current packet, or the next one.
    [[nodiscard]] std::span<std::byte> GetNext();
    void Advance(std::size_t size) noexcept { _offset += size; }
    void Write(std::span<const std::byte> bytes);
    // The packet that comes to its end here is not full: what follows begins in the next.
    void EndPacket();
    // Returns those with something in them; the last one ends where the data does. The
    // others go to the front of `free`.
    [[nodiscard]] IPacket::List Finish(IPacket::List& free);

private:
    IPacket::List _packets;
    void GoToNextPacket();

    IPacket::List::Iterator _packet;
    std::size_t _used = 1;
    std::size_t _offset;
};

} // namespace FastTransport::Protocol
