#include "ResponseGetXattrJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <linux/limits.h>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <sys/xattr.h>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerXattr.hpp"
#include "Xattr.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseGetXattrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    // Returns 0 or an errno.
    int Read(const std::filesystem::path& path, bool followsLinks, const std::string& name, bool listTrusted, std::string& value)
    {
        const bool list = name.empty();
        if (!list && !IsServedXattr(name)) {
            return EOPNOTSUPP;
        }
        static_assert(XATTR_LIST_MAX <= XATTR_SIZE_MAX);
        value.resize(XATTR_SIZE_MAX);
        const ssize_t size = list
            ? (followsLinks ? listxattr : llistxattr)(path.c_str(), value.data(), value.size())
            : (followsLinks ? getxattr : lgetxattr)(path.c_str(), name.c_str(), value.data(), value.size());
        if (size < 0) {
            return errno;
        }
        value.resize(static_cast<std::size_t>(size));
        if (list) {
            value = KeepServedXattrs(value, listTrusted);
        }
        return 0;
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseGetXattrJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseGetXattrJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    fuse_ino_t inode = 0;
    std::string name;
    std::uint64_t size = 0;
    std::uint8_t listTrusted = 0;
    reader >> requestId;
    reader >> inode;
    reader >> name;
    reader >> size;
    reader >> listTrusted;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name;

    std::string value;
    const Leaf& leaf = GetLeaf(inode, fileTree);
    int error = Read(GetFilePath(leaf), FollowsLinks(leaf), name, listTrusted != 0, value);
    if (error == 0 && size != 0 && value.size() > size) {
        error = ERANGE;
    }

    writer << MessageType::ResponseGetXattr;
    writer << requestId;
    writer << error;
    if (error != 0) {
        return {};
    }
    writer << static_cast<std::uint8_t>(size == 0 ? 1 : 0);
    if (size == 0) {
        writer << static_cast<std::uint64_t>(value.size());
    } else {
        writer << value;
    }
    return {};
}

} // namespace FastTransport::TaskQueue
