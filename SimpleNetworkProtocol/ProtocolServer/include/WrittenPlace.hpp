#pragma once

#include <cstdint>
#include <sys/types.h>

namespace FastTransport::TaskQueue {

// Where a request writes, for RequestLane.
struct WrittenPlace {
    // The only file it changes or reads, the same number whatever handle or name it has.
    // 0 if there are more, or none is known.
    std::uint64_t file = 0;
    // If `end` is not 0, it may run beside others of the same handle that do not write
    // the same bytes.
    std::uint64_t handle = 0;
    off_t begin = 0;
    off_t end = 0;
} __attribute__((aligned(32)));

[[nodiscard]] inline bool MayRunBeside(const WrittenPlace& place) noexcept { return place.end != 0; }

} // namespace FastTransport::TaskQueue
