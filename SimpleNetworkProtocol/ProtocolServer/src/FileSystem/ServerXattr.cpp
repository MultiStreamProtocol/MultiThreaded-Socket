#include "ServerXattr.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <fcntl.h>
#include <filesystem>
#include <string>
#include <string_view>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/xattr.h>
#include <unistd.h>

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

namespace {
    // Called for each entry of a listing. With more names the client asks.
    using Names = std::array<char, 1024>;

    // `size`: what listxattr returned.
    bool AreNoneServed(const Names& names, ssize_t size)
    {
        if (size < 0) {
            return errno == EOPNOTSUPP;
        }
        return KeepServedXattrs({ names.data(), static_cast<std::size_t>(size) }, true).empty();
    }
} // namespace

bool HasNoXattrs(const std::filesystem::path& path)
{
    Names names; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    return AreNoneServed(names, llistxattr(path.c_str(), names.data(), names.size()));
}

bool HasNoXattrs(int directory, const std::string& name)
{
    Names names; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
#ifdef SYS_listxattrat
    const ssize_t size = syscall(SYS_listxattrat, directory, name.c_str(), AT_SYMLINK_NOFOLLOW, names.data(), names.size()); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    // Linux has it since 6.13; a container may refuse what it does not know.
    if (size >= 0 || (errno != ENOSYS && errno != EPERM)) {
        return AreNoneServed(names, size);
    }
#endif
    return HasNoXattrs(std::filesystem::path("/proc/self/fd") / std::to_string(directory) / name);
}

} // namespace FastTransport::TaskQueue
