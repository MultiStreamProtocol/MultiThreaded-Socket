#pragma once

#include <cstdint>

#include "LocalFileHandle.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

struct FileHandle {
    LocalFileHandle localFile {};
    RemoteFileId remoteFile { RemoteFileId::Invalid };
    // Client, main queue: see ClientMetadata::TakeWriteError.
    std::uint64_t failedWritesSeen = 0;
} __attribute__((aligned(32)));

} // namespace FastTransport::FileSystem
