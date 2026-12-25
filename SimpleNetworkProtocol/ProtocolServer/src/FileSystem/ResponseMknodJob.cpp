#include "ResponseMknodJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>

#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseMknodJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseMknodJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseMknodJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t parentId = 0;
    std::string name;
    mode_t mode = 0;
    dev_t rdev = 0;
    uid_t uid = 0;
    gid_t gid = 0;
    reader >> request;
    reader >> parentId;
    reader >> name;
    reader >> mode;
    reader >> rdev;
    reader >> uid;
    reader >> gid;
    // Chosen by the client; 0 if it leaves that to the server.
    std::uint64_t newInode = 0;
    timespec mtime {};
    reader >> newInode;
    reader >> mtime;

    TRACER() << "Execute"
             << " request: " << request
             << " name: " << name
             << " mode: " << mode;

    Leaf& parent = GetLeaf(parentId, fileTree);
    const std::filesystem::path path = parent.GetFullPath() / name;

    writer << MessageType::ResponseMknod;
    writer << request;
    writer << parentId;
    writer << name;

    if (IsDone()) {
        const auto known = request == nullptr ? fileTree.FindIssuedLeaf(newInode) : nullptr;
        if (const int error = GetDoneResult(); error != 0) {
            writer << error;
        } else if (known != nullptr) {
            WriteKnownEntry(writer, *known);
        } else if (request == nullptr) {
            // Removed again since.
            writer << ENOENT;
        } else {
            WriteEntry(writer, parent, name, false, newInode);
        }
        return {};
    }

    const int result = S_ISDIR(mode) ? mkdir(path.c_str(), mode) : mknod(path.c_str(), mode, rdev); // NOLINT(bugprone-signed-bitwise)
    if (result != 0) {
        const int error = errno;
        std::error_code ignored;
        const bool sameType = std::filesystem::is_directory(path, ignored) == S_ISDIR(mode); // NOLINT(bugprone-signed-bitwise)
        // The last run of the server may have done it, or someone else was
        // faster than a client that did not wait: both see one entry.
        if (error != EEXIST || !sameType || (!MayBeDone() && request != nullptr)) {
            writer << SetResult(error);
            return {};
        }
        if (!MayBeDone()) {
            LOGGER() << "[ResponseMknodJob] " << "conflict: created by the client and by someone else: " << path;
        }
    }
    const bool created = result == 0 || MayBeDone();
    if (created) {
        SetCreatorAttributes(path, mode, uid, gid, mtime);
    }
    // After the last change to the file: see OwnChanges.
    fileTree.GetOwnChanges().Add(path);
    WriteEntry(writer, parent, name, created, newInode);

    return {};
}

} // namespace FastTransport::TaskQueue
