#pragma once

#include <cstdint>
#include <string_view>

namespace FastTransport::TaskQueue {

inline constexpr std::string_view TrustedXattrs = "trusted.";

// The extended attributes a client may see and change. Not system.* and
// security.*: the client's kernel would not act on them, so an ACL or a
// capability would only seem to be in force.
inline bool IsServedXattr(std::string_view name)
{
    return name.starts_with("user.") || name.starts_with(TrustedXattrs);
}

// In a listing, in fuse_attr::flags of an entry: the file has none of them. `ls -l`
// asks for the attributes of each file, and that need not go to the server. The
// kernel does not get the bit.
inline constexpr std::uint32_t NoXattrsFlag = 1U << 31U;

} // namespace FastTransport::TaskQueue
