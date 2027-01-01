#pragma once

#include <cstddef>
#include <span>

namespace FastTransport::Protocol {

// Whether StreamCopy is more than a copy. On ARM it is not: many of these CPUs see by themselves that whole
// lines are overwritten, and nothing was measured there.
#ifdef __SSE2__
inline constexpr bool CanStream = true;
#else
inline constexpr bool CanStream = false;
#endif

// Copies `source` over `target`, which is as long, past the CPU's cache where the CPU can. An
// ordinary write to memory that is not in the cache reads it first, though all of it is
// overwritten. For data that nobody reads soon: it has to come from the memory then.
void StreamCopy(std::span<const std::byte> source, std::span<std::byte> target);

} // namespace FastTransport::Protocol
