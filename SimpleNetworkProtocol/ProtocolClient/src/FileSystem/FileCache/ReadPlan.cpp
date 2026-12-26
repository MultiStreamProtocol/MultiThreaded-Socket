#include "ReadPlan.hpp"

#include <algorithm>
#include <cstddef>
#include <optional>
#include <sys/types.h>
#include <utility>

#include "BlockCache.hpp"
#include "PieceStatus.hpp"

namespace FastTransport::FileCache {

using FileSystem::BlockCache;
using FileSystem::PieceStatus;

namespace {
    constexpr auto BlockSize = static_cast<std::size_t>(BlockCache::BlockSize);

    // A read that touches a Zero block; nothing if it touches none.
    std::optional<ReadPlan> PlanZeros(const BlockCache& blocks, off_t offset, std::size_t size)
    {
        const auto begin = static_cast<std::size_t>(offset);
        const std::size_t first = begin / BlockSize;
        const std::size_t last = (begin + size - 1) / BlockSize;
        const bool zerosFirst = blocks.GetStatus(first) == PieceStatus::Zero;
        const bool zerosLast = blocks.GetStatus(last) == PieceStatus::Zero;
        if (!zerosFirst && !zerosLast) {
            return std::nullopt;
        }
        if (size > BlockCache::MaxKernelRead || last > first + 1) {
            // Not a kernel read (those fit in a block).
            return ReadPlan { .kind = ReadPlan::Kind::ForgetZeros };
        }
        if (zerosFirst && zerosLast) {
            return ReadPlan { .kind = ReadPlan::Kind::Zeros };
        }

        // From a Zero block into one with data, or the other way.
        const std::size_t boundary = last * BlockSize;
        const auto dataOffset = zerosFirst ? static_cast<off_t>(boundary) : offset;
        const std::size_t dataSize = zerosFirst ? begin + size - boundary : boundary - begin;
        const std::size_t dataBlock = zerosFirst ? last : first;
        if (auto memory = blocks.GetData(dataOffset, dataSize); memory.TotalSize() == dataSize) {
            return ReadPlan { .kind = zerosFirst ? ReadPlan::Kind::ZerosThenMemory : ReadPlan::Kind::MemoryThenZeros, .memory = std::move(memory) };
        }
        const auto status = blocks.GetStatus(dataBlock);
        if ((status == PieceStatus::NotFound || status == PieceStatus::InFlight) && !blocks.IsOnDisk(dataOffset, dataSize)) {
            // The Zero block stays.
            return ReadPlan { .kind = ReadPlan::Kind::Fetch, .block = dataBlock };
        }
        // The data is on disk or only partly in memory.
        return ReadPlan { .kind = ReadPlan::Kind::ForgetZeros };
    }
} // namespace

ReadPlan PlanRead(const BlockCache& blocks, off_t offset, std::size_t size)
{
    if (auto zeros = PlanZeros(blocks, offset, size)) {
        return std::move(*zeros);
    }

    auto memory = blocks.GetData(offset, size);
    const std::size_t inMemory = memory.TotalSize();
    if (inMemory == size) {
        return { .kind = ReadPlan::Kind::Memory, .memory = std::move(memory) };
    }
    // The first byte that is not in memory.
    const off_t missing = offset + static_cast<off_t>(inMemory);
    const std::size_t block = static_cast<std::size_t>(missing) / BlockSize;
    const std::size_t left = size - inMemory;
    if (blocks.IsOnDisk(missing, left)) {
        return { .kind = inMemory == 0 ? ReadPlan::Kind::Disk : ReadPlan::Kind::MemoryThenDisk, .block = block, .memory = std::move(memory) };
    }
    const std::size_t onDisk = std::min(left, ((block + 1) * BlockSize) - static_cast<std::size_t>(missing));
    if (inMemory != 0 || onDisk == left || !blocks.IsOnDisk(missing, onDisk)) {
        return { .kind = ReadPlan::Kind::Fetch, .block = block };
    }
    // All of the next block's part, or it would be put at the wrong place.
    memory = blocks.GetData(missing + static_cast<off_t>(onDisk), left - onDisk);
    if (memory.TotalSize() != left - onDisk) {
        return { .kind = ReadPlan::Kind::Fetch, .block = block + 1 };
    }
    return { .kind = ReadPlan::Kind::DiskThenMemory, .block = block, .memory = std::move(memory) };
}

} // namespace FastTransport::FileCache
