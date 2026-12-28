#pragma once

#include <cstddef>
#include <sys/types.h>

namespace FastTransport::FileSystem {

// The largest read the kernel sends: the mount sets max_read to it
// (FileSystem::Start). Without it the kernel reads up to max_pages (1 MiB
// and more with libfuse 3.18).
inline constexpr std::size_t MaxKernelReadSize = 128UL * 1024;
// The unit the client fetches, caches and evicts, whatever the size of a packet: the
// last packet of a block may be partly filled. It must hold the largest read the
// kernel sends: the read path handles a read that spans two blocks, not three.
inline constexpr ssize_t CacheBlockSize = 128L * 1024;
static_assert(static_cast<std::size_t>(CacheBlockSize) >= MaxKernelReadSize);

} // namespace FastTransport::FileSystem
