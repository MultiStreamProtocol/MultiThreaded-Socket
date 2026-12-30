#pragma once

#include <cstddef>

namespace FastTransport::TaskQueue {

// The server sends a directory at once only if it has no more in it (ResponseDirectoryJob).
inline constexpr std::size_t MaxDirectoryEntries = 1000;

} // namespace FastTransport::TaskQueue
