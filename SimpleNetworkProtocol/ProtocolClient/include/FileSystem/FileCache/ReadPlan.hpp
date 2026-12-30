#pragma once

#include <cstddef>
#include <cstdint>
#include <sys/types.h>

#include "FileCache/BufferView.hpp"

namespace FastTransport::FileSystem {
class BlockCache;
} // namespace FastTransport::FileSystem

namespace FastTransport::FileCache {

// Where the bytes of a read come from. The parts together are the whole read:
// if one is missing, the plan is to fetch its block.
struct ReadPlan {
    enum class Kind : std::uint8_t {
        Memory,
        Disk,
        DiskThenMemory,
        MemoryThenDisk,
        // Of blocks past a truncate (BlockCache::Truncate).
        Zeros,
        ZerosThenMemory,
        MemoryThenZeros,
        // `block` is missing or too short.
        Fetch,
        // The zeros cannot be a part of the reply: make their blocks NotFound
        // (BlockCache::ForgetZeros, StoreZeros) and plan again.
        ForgetZeros,
    };

    Kind kind;
    // Fetch: the one to fetch. With a part on disk: the first one there.
    std::size_t block = 0;
    // The part in memory, pinned.
    FileSystem::FileCache::BufferView memory {};
} __attribute__((aligned(128)));

// On the file's shard. Changes nothing. The read ends before the end of the file.
[[nodiscard]] ReadPlan PlanRead(const FileSystem::BlockCache& blocks, off_t offset, std::size_t size);

} // namespace FastTransport::FileCache
