#include "ServerXattr.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <filesystem>
#include <string>
#include <string_view>
#include <sys/types.h>
#include <sys/xattr.h>

#include "Xattr.hpp"

namespace FastTransport::TaskQueue {

std::string KeepServedXattrs(std::string_view names, bool trusted)
{
    std::string served;
    while (!names.empty()) {
        const std::string_view name = names.substr(0, names.find('\0'));
        if (IsServedXattr(name) && (trusted || !name.starts_with(TrustedXattrs))) {
            served.append(name).push_back('\0');
        }
        names.remove_prefix(std::min(name.size() + 1, names.size()));
    }
    return served;
}

bool HasNoXattrs(const std::filesystem::path& path)
{
    // Called for each entry of a listing. With more names the client asks.
    std::array<char, 1024> names; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    const ssize_t size = llistxattr(path.c_str(), names.data(), names.size());
    if (size < 0) {
        return errno == EOPNOTSUPP;
    }
    return KeepServedXattrs({ names.data(), static_cast<std::size_t>(size) }, true).empty();
}

} // namespace FastTransport::TaskQueue
