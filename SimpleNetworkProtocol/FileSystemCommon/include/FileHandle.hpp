#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

struct FileHandle {
    RemoteFileId remoteFile { RemoteFileId::Invalid };
    // Client: KernelReadAhead has it, nobody else may change it.
    bool readsAhead = false;
    // Client, main queue: see ClientMetadata::TakeWriteError.
    std::uint64_t failedWritesSeen = 0;
    // Client, main queue, a directory: the names in it when the listing began, if the client
    // answers it (RequestReadDirPlusJob). An offset is a place in them.
    std::optional<std::vector<std::string>> names;
    // If they are not all yet: these are the ones up to here.
    std::optional<std::string> namesUpTo;
} __attribute__((aligned(128)));

} // namespace FastTransport::FileSystem
