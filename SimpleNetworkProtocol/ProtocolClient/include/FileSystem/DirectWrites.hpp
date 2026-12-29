#pragma once

#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>

#include "RemoteFileSystem.hpp"

namespace FastTransport::TaskQueue {

// For the reply to an open or a create, with `flags` set. Nobody reads through a
// write-only file, so the kernel need not copy what is written into its page
// cache first. It drops the pages other open files of the inode have read.
inline void SetDirectWrites(fuse_file_info& fileInfo) noexcept
{
    fileInfo.direct_io = RemoteFileSystem::directWritesSafe && (fileInfo.flags & O_ACCMODE) == O_WRONLY ? 1 : 0; // NOLINT(bugprone-signed-bitwise)
}

} // namespace FastTransport::TaskQueue
