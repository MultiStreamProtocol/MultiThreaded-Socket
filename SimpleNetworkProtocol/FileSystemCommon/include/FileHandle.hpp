#pragma once

#include "LocalFileHandle.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

struct FileHandle {
    LocalFileHandle localFile {};
    RemoteFileId remoteFile { RemoteFileId::Invalid };
} __attribute__((aligned(16)));

} // namespace FastTransport::FileSystem
