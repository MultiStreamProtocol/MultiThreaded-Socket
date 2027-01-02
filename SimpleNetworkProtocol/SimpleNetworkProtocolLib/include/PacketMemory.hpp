#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace FastTransport::Protocol {

// The memory of many packets, one after another. The system gives the program a page of it only
// when something is written there first, so packets that were never needed take none (FreePackets).
class PacketMemory {
public:
    PacketMemory(std::size_t count, std::size_t payloadSize);
    PacketMemory(const PacketMemory& that) = delete;
    PacketMemory(PacketMemory&& that) = delete;
    PacketMemory& operator=(const PacketMemory& that) = delete;
    PacketMemory& operator=(PacketMemory&& that) = delete;
    ~PacketMemory();

    // Whether the header lies before the payload. If not, the payload begins at a page, so
    // that files can be written past the page cache.
    [[nodiscard]] bool HasHeaders() const noexcept { return _hasHeaders; }
    // Of one packet.
    [[nodiscard]] std::span<std::byte> Get(std::size_t index) const;

    // What the packet holds is lost, and it must not be used until Claim. A page goes back to
    // the system once all the packets on it are released. Any thread, for different packets.
    void Release(std::size_t index);
    void Claim(std::size_t index);

private:
    // The system is taking the page: who claims a packet on it waits that long.
    static constexpr std::uint16_t Leaving = 0xFFFF;

    [[nodiscard]] std::size_t GetFirstPage(std::size_t index) const;
    [[nodiscard]] std::size_t GetLastPage(std::size_t index) const;
    [[nodiscard]] std::size_t CountPackets(std::size_t page) const;

    std::size_t _count;
    bool _hasHeaders;
    std::size_t _size;
    std::size_t _stride;
    std::span<std::byte> _memory;
    std::vector<std::atomic<std::uint16_t>> _released; // packets on each page
};

} // namespace FastTransport::Protocol
