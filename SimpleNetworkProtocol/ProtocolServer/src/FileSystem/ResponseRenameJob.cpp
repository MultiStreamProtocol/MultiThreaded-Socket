#include "ResponseRenameJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>

#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseRenameJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseRenameJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseRenameJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t clientParent = 0;
    fuse_ino_t parentId = 0;
    std::string name;
    fuse_ino_t clientNewParent = 0;
    fuse_ino_t newParentId = 0;
    std::string newName;
    std::uint32_t flags = 0;
    reader >> request;
    reader >> clientParent;
    reader >> parentId;
    reader >> name;
    reader >> clientNewParent;
    reader >> newParentId;
    reader >> newName;
    reader >> flags;

    TRACER() << "Execute"
             << " request: " << request
             << " name: " << name
             << " newName: " << newName
             << " flags: " << flags;

    Leaf& parent = GetLeaf(parentId, fileTree);
    Leaf& newParent = GetLeaf(newParentId, fileTree);
    // The kernel keeps the new name.
    fileTree.WatchDirectory(newParent);
    const std::filesystem::path path = parent.GetFullPath() / name;
    const std::filesystem::path newPath = newParent.GetFullPath() / newName;

    const int result = renameat2(AT_FDCWD, path.c_str(), AT_FDCWD, newPath.c_str(), flags);
    const int error = result == 0 ? 0 : errno;
    if (error == 0) {
        fileTree.GetOwnChanges().Add(path);
        fileTree.GetOwnChanges().Add(newPath);
        if ((flags & RENAME_EXCHANGE) != 0) {
            parent.ExchangeChildren(name, newParent, newName);
        } else {
            parent.MoveChild(name, newParent, newName);
        }
    }

    writer << MessageType::ResponseRename;
    writer << request;
    writer << clientParent;
    writer << name;
    writer << clientNewParent;
    writer << newName;
    writer << flags;
    writer << error;

    return {};
}

} // namespace FastTransport::TaskQueue
