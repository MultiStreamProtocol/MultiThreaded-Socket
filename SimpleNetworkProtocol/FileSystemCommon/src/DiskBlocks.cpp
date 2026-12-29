#include "DiskBlocks.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "BlockSize.hpp"

namespace FastTransport::FileSystem {

std::optional<std::size_t> DiskBlocks::GetFirst() const
{
    return _blocks.empty() ? std::nullopt : std::optional(*_blocks.begin());
}

std::shared_ptr<const void> DiskBlocks::Pin(off_t offset, std::size_t size)
{
    std::erase_if(_reads, [](const auto& read) { return read.expired(); });
    const auto first = static_cast<std::size_t>(offset / CacheBlockSize);
    const auto last = (static_cast<std::size_t>(offset) + std::max<std::size_t>(size, 1) - 1) / static_cast<std::size_t>(CacheBlockSize);
    auto read = std::make_shared<const Read>(first, last);
    _reads.push_back(read);
    return read;
}

std::optional<std::size_t> DiskBlocks::GetFirstFreeable(const std::function<bool(std::size_t)>& isNeeded) const
{
    std::set<std::size_t> beingRead;
    for (const auto& pin : _reads) {
        if (const auto read = pin.lock(); read != nullptr) {
            for (std::size_t index = read->first; index <= read->second; ++index) {
                beingRead.insert(index);
            }
        }
    }
    const auto block = std::ranges::find_if(_blocks, [&](std::size_t index) { return !beingRead.contains(index) && !_storing.contains(index) && !isNeeded(index); });
    return block == _blocks.end() ? std::nullopt : std::optional(*block);
}

std::pair<off_t, off_t> DiskBlocks::GetHole(std::size_t index) const
{
    constexpr std::uint64_t Page = 4096;
    constexpr auto BlockSize = static_cast<std::uint64_t>(CacheBlockSize);
    // Unsigned: the block with the largest offset goes on past it.
    constexpr auto Largest = static_cast<std::uint64_t>(std::numeric_limits<off_t>::max());
    auto begin = static_cast<std::uint64_t>(index) * BlockSize;
    auto end = begin + BlockSize;
    if (index > 0 && !_blocks.contains(index - 1)) {
        begin -= begin % Page;
    }
    if (!_blocks.contains(index + 1)) {
        end += (Page - (end % Page)) % Page;
    }
    end = std::min(end, Largest);
    return { static_cast<off_t>(begin), static_cast<off_t>(end - begin) };
}

} // namespace FastTransport::FileSystem
