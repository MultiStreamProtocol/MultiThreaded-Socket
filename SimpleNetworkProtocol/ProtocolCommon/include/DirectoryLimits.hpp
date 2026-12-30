#pragma once

#include <cstddef>

namespace FastTransport::TaskQueue {

// In one part of a directory (ResponseDirectoryJob).
inline constexpr std::size_t MaxDirectoryEntries = 1000;
// Of a larger directory the server sends nothing.
inline constexpr std::size_t MaxPartedDirectoryEntries = 20000;

} // namespace FastTransport::TaskQueue
