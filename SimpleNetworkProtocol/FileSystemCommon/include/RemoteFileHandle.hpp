#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "DirectWrites.hpp"
#include "File.hpp"

namespace FastTransport::FileSystem {

struct RemoteFileHandle {
    std::unique_ptr<File> file2;
    // Why the file could not be opened. The client was not waiting for the open
    // (RemoteFileHandleRegistry::RegisterAs): whatever uses the handle gets it.
    int openError = 0;
    // Of a directory being listed: its names as of the last page at offset 0,
    // sorted. An offset in the listing counts them. Main queue only.
    std::optional<std::vector<std::string>> names;
    DirectWrites directWrites;
} __attribute__((aligned(128)));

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
// Set too in those of files the client reads before the application opens them (FileReadAhead).
inline constexpr std::uint64_t AheadFileIdBit = 1ULL << 62U;

[[nodiscard]] constexpr bool IsAheadFile(RemoteFileId handleId) noexcept
{
    constexpr auto Bits = ClientFileIdBit | AheadFileIdBit;
    return (std::to_underlying(handleId) & Bits) == Bits;
}

inline std::ostream& operator<<(std::ostream& stream, RemoteFileId handleId) // NOLINT(fuchsia-overloaded-operator)
{
    return stream << std::to_underlying(handleId);
}

} // namespace FastTransport::FileSystem
