#pragma once

#include <cstdint>
#include <memory>
#include <ostream>
#include <utility>

#include "File.hpp"

namespace FastTransport::FileSystem {

struct RemoteFileHandle {
    std::unique_ptr<File> file2;
    // Why the file could not be opened. The client was not waiting for the open
    // (RemoteFileHandleRegistry::RegisterAs): whatever uses the handle gets it.
    int openError = 0;
} __attribute__((aligned(16)));

// Opaque wire ID of a server-side RemoteFileHandle. Issued from a monotonically
// increasing counter, by RemoteFileHandleRegistry or by the client that opens
// without waiting (ClientSession::NewClientFileId), and never reused, so a stale ID
// (e.g. a queued Read for a file that was already released) can never resolve to
// a different, newer handle. `Invalid` (0) is never issued and means "no handle".
enum class RemoteFileId : std::uint64_t {
    Invalid = 0,
};

// Set in the IDs the client issues, so they never meet the server's.
inline constexpr std::uint64_t ClientFileIdBit = 1ULL << 63U;

inline std::ostream& operator<<(std::ostream& stream, RemoteFileId handleId) // NOLINT(fuchsia-overloaded-operator)
{
    return stream << std::to_underlying(handleId);
}

} // namespace FastTransport::FileSystem
