#include "ResponseMknodJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <system_error>
#include <unistd.h>

#include "EntryName.hpp"
#include "FileKind.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseMknodJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    int Make(const std::filesystem::path& path, mode_t mode, dev_t rdev, const std::string& linkTarget)
    {
        switch (ToFileKind(mode)) {
        case FileKind::Directory:
            return mkdir(path.c_str(), mode);
        case FileKind::Symlink:
            return symlink(linkTarget.c_str(), path.c_str());
        case FileKind::Regular:
            break;
        }
        return mknod(path.c_str(), mode, rdev);
    }

    // Whether what is there is what the client wants to make.
    bool IsSame(const std::filesystem::path& path, mode_t mode, const std::string& linkTarget)
    {
        std::error_code ignored;
        const auto kind = ToFileKind(std::filesystem::symlink_status(path, ignored).type());
        return kind == ToFileKind(mode) && (kind != FileKind::Symlink || std::filesystem::read_symlink(path, ignored) == linkTarget);
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseMknodJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseMknodJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t parentId = 0;
    std::string name;
    mode_t mode = 0;
    dev_t rdev = 0;
    uid_t uid = 0;
    gid_t gid = 0;
    reader >> requestId;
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
    std::string linkTarget;
    reader >> linkTarget;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name
             << " mode: " << mode;

    Leaf& parent = GetLeaf(parentId, fileTree);
    const std::filesystem::path path = parent.GetFullPath() / name;

    writer << MessageType::ResponseMknod;
    writer << requestId;
    writer << parentId;
    writer << name;

    // Before IsDone: whether a request is repeated is the client's word.
    if (const int error = reader.IsBad() ? EIO : CheckEntryName(name); error != 0) {
        writer << SetResult(error);
        return {};
    }

    if (IsDone()) {
        const auto known = requestId == NoWaitingRequest ? fileTree.GetServerFiles().FindIssuedLeaf(newInode) : nullptr;
        if (const int error = GetDoneResult(); error != 0) {
            writer << error;
        } else if (known != nullptr) {
            WriteKnownEntry(writer, *known);
        } else if (requestId == NoWaitingRequest) {
            // Removed again since.
            writer << ENOENT;
        } else {
            WriteEntry(writer, parent, name, false, newInode);
        }
        return {};
    }

    const int result = Make(path, mode, rdev, linkTarget);
    if (result != 0) {
        const int error = errno;
        // The last run of the server may have done it, or someone else was
        // faster than a client that did not wait: both see one entry.
        if (error != EEXIST || !IsSame(path, mode, linkTarget) || (!MayBeDone() && requestId != NoWaitingRequest)) {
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
    fileTree.GetServerFiles().GetOwnChanges().Add(path);
    WriteEntry(writer, parent, name, created, newInode);

    return {};
}

} // namespace FastTransport::TaskQueue
