#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "RequestLog.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// A name of a file or directory that a server started anew is told
// (MessageType::RequestReclaimLeaves).
struct ReclaimedLeaf {
    const FileSystem::Leaf* leaf;
    const FileSystem::Leaf* directory;
    std::string name;
    // What the client holds of it; 0 for the other names of the same file.
    std::uint64_t lookups;
} __attribute__((aligned(64)));

// Main queue. The names as the server has them after request `done`: the client
// may be ahead of it by the changes among `requests` (LocalChange). Directories
// come before what is in them.
[[nodiscard]] std::vector<ReclaimedLeaf> CollectReclaimedLeaves(const FileSystem::Leaf& root, const std::map<std::uint64_t, RequestLog::Request>& requests, std::uint64_t done);

} // namespace FastTransport::TaskQueue
