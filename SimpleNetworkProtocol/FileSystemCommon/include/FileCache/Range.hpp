#pragma once

#include <atomic>
#include <cstddef>
#include <memory>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "IPacket.hpp"
#include "MultiList.hpp"

namespace FastTransport::Protocol {
class IPacket;
} // namespace FastTransport::Protocol

namespace FastTransport::FileSystem::FileCache {

// The data of one block in memory: a run of packets from the start of the block.
// Never changed while it is in the cache: newer data comes as another Range.
class Range final {
public:
    using Data = Containers::MultiList<std::unique_ptr<Protocol::IPacket>>;
    Range(off_t offset, size_t size, Data&& data);
    Range(const Range&) = delete;
    Range(Range&&) = delete;
    Range& operator=(const Range&) = delete;
    Range& operator=(Range&&) = delete;
    ~Range();

    [[nodiscard]] off_t GetOffset() const noexcept { return _offset; }
    [[nodiscard]] size_t GetSize() const noexcept { return _size; }
    [[nodiscard]] const Data& GetPackets() const noexcept { return _data; }
    [[nodiscard]] Data& GetPackets() noexcept { return _data; }

    // A pinned Range is not evicted and keeps its packets: a reply points into them.
    // Pin() is called from the cached-tree thread; Unpin() may be called from any thread.
    void Pin() const noexcept { _pins.fetch_add(1, std::memory_order_relaxed); }
    // The thread that sees the last pin gone reuses the packets: the reads of the
    // reply must be over for it.
    void Unpin() const noexcept { _pins.fetch_sub(1, std::memory_order_release); }
    [[nodiscard]] bool IsPinned() const noexcept { return _pins.load(std::memory_order_acquire) > 0; }

private:
    off_t _offset;
    size_t _size;
    Data _data;
    mutable std::atomic<int> _pins { 0 };
};

// RAII handle that unpins a set of Ranges when destroyed.
// Constructed on the cached-tree thread (via BlockCache::GetData), destroyed on the
// disk thread when the owning ReadFileCacheJob finishes. Owns shared_ptr to
// keep the Range alive even if BlockCache::ExtractBlock evicts the cache entry while
// the disk thread still holds the pin.
class RangePin {
public:
    RangePin() = default;
    explicit RangePin(std::vector<std::shared_ptr<const Range>> ranges)
        : _ranges(std::move(ranges))
    {
    }
    RangePin(const RangePin&) = delete;
    RangePin& operator=(const RangePin&) = delete;
    RangePin(RangePin&&) = default;
    RangePin& operator=(RangePin&& that) noexcept
    {
        if (this != &that) {
            Unpin();
            _ranges = std::exchange(that._ranges, {});
        }
        return *this;
    }
    ~RangePin() { Unpin(); }

private:
    void Unpin() const noexcept
    {
        for (const auto& range : _ranges) {
            range->Unpin();
        }
    }

    std::vector<std::shared_ptr<const Range>> _ranges;
};

} // namespace FastTransport::FileSystem::FileCache
