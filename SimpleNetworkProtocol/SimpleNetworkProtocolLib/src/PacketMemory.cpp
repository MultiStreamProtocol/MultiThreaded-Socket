#include "PacketMemory.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#ifdef __linux__
#include <cerrno>
#include <sys/mman.h>
#include <system_error>
#else
#include <new>
#endif

#include "HeaderTypes.hpp"
#include "PayloadSize.hpp"

namespace FastTransport::Protocol {

namespace {
    // Packets next to each other are used by different threads.
    constexpr std::size_t CacheLine = 64;

#ifdef __linux__
    std::byte* Reserve(std::size_t size)
    {
        void* const memory = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0); // NOLINT(misc-include-cleaner)
        if (memory == MAP_FAILED) { // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
            throw std::system_error(errno, std::generic_category(), "no memory for the packets");
        }
        return static_cast<std::byte*>(memory);
    }
    void Free(std::span<std::byte> memory) { munmap(memory.data(), memory.size()); }
    void ReturnToSystem(std::span<std::byte> pages) { madvise(pages.data(), pages.size(), MADV_DONTNEED); }
#else
    std::byte* Reserve(std::size_t size) { return static_cast<std::byte*>(::operator new(size, std::align_val_t(PageSize))); }
    void Free(std::span<std::byte> memory) { ::operator delete(memory.data(), std::align_val_t(PageSize)); }
    void ReturnToSystem(std::span<std::byte> /*pages*/) { }
#endif
} // namespace

PacketMemory::PacketMemory(std::size_t count, std::size_t payloadSize)
    : _count(count)
    , _hasHeaders(!HoldsWholePages(payloadSize))
    , _size(payloadSize + (_hasHeaders ? HeaderSize : 0))
    , _stride((_size + CacheLine - 1) / CacheLine * CacheLine)
    , _released(((count * _stride) + PageSize - 1) / PageSize)
{
    if (const std::size_t size = _released.size() * PageSize; size != 0) {
        _memory = { Reserve(size), size };
    }
}

PacketMemory::~PacketMemory()
{
    if (!_memory.empty()) {
        Free(_memory);
    }
}

std::span<std::byte> PacketMemory::Get(std::size_t index) const
{
    return _memory.subspan(index * _stride, _size);
}

std::size_t PacketMemory::GetFirstPage(std::size_t index) const
{
    return index * _stride / PageSize;
}

std::size_t PacketMemory::GetLastPage(std::size_t index) const
{
    return (((index + 1) * _stride) - 1) / PageSize;
}

std::size_t PacketMemory::CountPackets(std::size_t page) const
{
    const std::size_t first = page * PageSize / _stride;
    const std::size_t last = std::min(_count - 1, (((page + 1) * PageSize) - 1) / _stride);
    return last - first + 1;
}

void PacketMemory::Release(std::size_t index)
{
    for (std::size_t page = GetFirstPage(index); page <= GetLastPage(index); page++) {
        auto& released = _released[page];
        const auto all = static_cast<std::uint16_t>(CountPackets(page));
        auto now = static_cast<std::uint16_t>(released.fetch_add(1, std::memory_order_acq_rel) + 1);
        if (now == all && released.compare_exchange_strong(now, Leaving, std::memory_order_acq_rel)) {
            ReturnToSystem(_memory.subspan(page * PageSize, PageSize));
            released.store(all, std::memory_order_release);
            released.notify_all();
        }
    }
}

void PacketMemory::Claim(std::size_t index)
{
    for (std::size_t page = GetFirstPage(index); page <= GetLastPage(index); page++) {
        auto& released = _released[page];
        auto now = released.load(std::memory_order_acquire);
        while (true) {
            if (now == Leaving) {
                released.wait(Leaving, std::memory_order_acquire);
                now = released.load(std::memory_order_acquire);
            } else if (released.compare_exchange_weak(now, static_cast<std::uint16_t>(now - 1), std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }
    }
}

} // namespace FastTransport::Protocol
