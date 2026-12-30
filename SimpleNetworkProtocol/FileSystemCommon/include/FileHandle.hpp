#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "LocalFileHandle.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

struct FileHandle {
    LocalFileHandle localFile {};
    RemoteFileId remoteFile { RemoteFileId::Invalid };
    // Client, main queue: see ClientMetadata::TakeWriteError.
    std::uint64_t failedWritesSeen = 0;
    // Client, main queue, a directory: the names in it when the listing began, if the client
    // answers it (RequestReadDirPlusJob). An offset is a place in them.
    std::optional<std::vector<std::string>> names;
} __attribute__((aligned(64)));

} // namespace FastTransport::FileSystem
