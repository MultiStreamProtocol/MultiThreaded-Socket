#include "ResponseSetXattrJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <stop_token>
#include <string>
#include <sys/xattr.h>

#include "FileTree.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "OwnChanges.hpp"
#include "Xattr.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseSetXattrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseSetXattrJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseSetXattrJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t clientInode = 0;
    std::uint64_t inode = 0;
    std::string name;
    std::uint8_t sets = 0;
    int flags = 0;
    std::string value;
    reader >> requestId;
    reader >> clientInode;
    reader >> inode;
    reader >> name;
    reader >> sets;
    reader >> flags;
    reader >> value;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name
             << " sets: " << static_cast<int>(sets);

    writer << MessageType::ResponseSetXattr;
    writer << requestId;
    writer << clientInode;

    if (reader.IsBad()) {
        writer << SetResult(EIO);
        return {};
    }
    if (IsDone()) {
        writer << GetDoneResult();
        return {};
    }
    if (!IsServedXattr(name)) {
        writer << SetResult(EOPNOTSUPP);
        return {};
    }

    const Leaf& leaf = GetLeaf(inode, fileTree);
    const std::filesystem::path path = GetFilePath(leaf);
    const int result = sets != 0 ? setxattr(path.c_str(), name.c_str(), value.data(), value.size(), flags) : removexattr(path.c_str(), name.c_str());
    int error = result == 0 ? 0 : errno;
    // The last run of the server did it.
    if (MayBeDone() && ((sets != 0 && error == EEXIST) || (sets == 0 && error == ENODATA))) {
        error = 0;
    }
    if (error == 0 && !leaf.IsDetached()) {
        fileTree.GetServerFiles().GetOwnChanges().Add(path);
    }
    writer << SetResult(error);
    return {};
}

} // namespace FastTransport::TaskQueue
