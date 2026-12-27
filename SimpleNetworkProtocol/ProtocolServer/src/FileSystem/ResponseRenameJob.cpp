#include "ResponseRenameJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <filesystem>
#include <stop_token>
#include <string>

#include "EntryName.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseRenameJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseRenameJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseRenameJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t clientParent = 0;
    std::uint64_t parentId = 0;
    std::string name;
    std::uint64_t clientNewParent = 0;
    std::uint64_t newParentId = 0;
    std::string newName;
    std::uint32_t flags = 0;
    reader >> requestId;
    reader >> clientParent;
    reader >> parentId;
    reader >> name;
    reader >> clientNewParent;
    reader >> newParentId;
    reader >> newName;
    reader >> flags;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name
             << " newName: " << newName
             << " flags: " << flags;

    Leaf& parent = GetLeaf(parentId, fileTree);
    Leaf& newParent = GetLeaf(newParentId, fileTree);
    int error = reader.IsBad() ? EIO : CheckEntryName(name);
    if (error == 0) {
        error = CheckEntryName(newName);
    }
    if (error == 0) {
        // The kernel keeps the new name.
        fileTree.GetServerFiles().WatchDirectory(newParent);
    }
    const std::filesystem::path path = parent.GetFullPath() / name;
    const std::filesystem::path newPath = newParent.GetFullPath() / newName;

    if (error != 0) {
        SetResult(error);
    } else if (IsDone()) {
        error = GetDoneResult();
    } else {
        // The server was started anew and may have done it before. A second
        // exchange would undo the first: nobody knows, so the application is told.
        const bool unknown = MayBeDone() && (flags & RENAME_EXCHANGE) != 0;
        errno = EIO;
        const int result = unknown ? -1 : renameat2(AT_FDCWD, path.c_str(), AT_FDCWD, newPath.c_str(), flags);
        error = result == 0 ? 0 : errno;
        std::error_code ignored;
        if (MayBeDone() && error == ENOENT && std::filesystem::symlink_status(newPath, ignored).type() != std::filesystem::file_type::not_found) {
            // Done before.
            error = 0;
        }
        SetResult(error);
        if (error == 0) {
            fileTree.GetServerFiles().GetOwnChanges().Add(path);
            fileTree.GetServerFiles().GetOwnChanges().Add(newPath);
        }
    }
    // One that was done before is in the tree under its new name already
    // (ResponseReclaimLeavesJob, ResponseReclaimRenameJob): what has the old
    // name now is another file, and the target is not one it replaces.
    if (error == 0) {
        if ((flags & RENAME_EXCHANGE) != 0) {
            parent.ExchangeChildren(name, newParent, newName);
        } else if (!IsDone() && (!MayBeDone() || parent.FindChild(name) != nullptr)) {
            parent.MoveChild(name, newParent, newName);
        }
    }

    writer << MessageType::ResponseRename;
    writer << requestId;
    writer << clientParent;
    writer << name;
    writer << clientNewParent;
    writer << newName;
    writer << flags;
    writer << error;

    return {};
}

} // namespace FastTransport::TaskQueue
