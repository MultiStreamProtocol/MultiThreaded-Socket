#pragma once

#include <cstdint>
#include <memory>
#include <ostream>
#include <utility>

#include "File.hpp"

namespace FastTransport::FileSystem {

struct RemoteFileHandle {
    std::unique_ptr<File> file2;
} __attribute__((aligned(8)));

// Opaque wire ID of a server-side RemoteFileHandle. Issued by
// RemoteFileHandleRegistry from a monotonically increasing counter and never
// reused, so a stale ID (e.g. a queued Read for a file that was already
// released) can never resolve to a different, newer handle. `Invalid` (0) is
// never issued and means "no handle".
enum class RemoteFileId : std::uint64_t {
    Invalid = 0,
};

inline std::ostream& operator<<(std::ostream& stream, RemoteFileId handleId) // NOLINT(fuchsia-overloaded-operator)
{
    return stream << std::to_underlying(handleId);
}

} // namespace FastTransport::FileSystem
