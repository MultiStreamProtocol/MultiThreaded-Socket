#pragma once

#ifdef __linux__

#include <fuse3/fuse_lowlevel.h>

#include "Leaf.hpp"

namespace FastTransport::Test {

inline fuse_ino_t InodeOf(const FileSystem::Leaf& leaf)
{
    return static_cast<fuse_ino_t>(reinterpret_cast<std::uintptr_t>(&leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

} // namespace FastTransport::Test

#endif // __linux__
