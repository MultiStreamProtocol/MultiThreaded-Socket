#pragma once

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <sys/types.h>

#include "IPacket.hpp"

namespace FastTransport::TaskQueue {

// Reads what the kernel gives to write into the payloads of `packets`, from
// `offset` of the first one on. It comes from a pipe, so these are the only bytes
// of it the process has; libfuse has already read small writes (less than a page)
// into memory of its own. Returns how many bytes it read, or -errno.
[[nodiscard]] ssize_t ReadFuseBuffer(fuse_bufvec& source, const Protocol::IPacket::List& packets, std::size_t offset);

} // namespace FastTransport::TaskQueue
