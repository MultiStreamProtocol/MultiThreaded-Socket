#include "ResponseCreateJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <unistd.h>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseCreateJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    // Creates the file if it does not exist (honouring O_EXCL and O_TRUNC).
    // Returns 0 or an errno; `created` tells whether this call made the file.
    int CreateFile(const std::filesystem::path& path, int flags, mode_t mode, bool& created)
    {
        constexpr mode_t PermissionBits = 07777;
        const int openFlags = O_CREAT | O_RDONLY | O_CLOEXEC | (flags & O_TRUNC); // NOLINT(hicpp-signed-bitwise)
        created = true;
        int file = open(path.c_str(), openFlags | O_EXCL, mode & PermissionBits); // NOLINT(hicpp-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
        if (file < 0 && errno == EEXIST && (flags & O_EXCL) == 0) { // NOLINT(hicpp-signed-bitwise)
            created = false;
            file = open(path.c_str(), openFlags, mode & PermissionBits); // NOLINT(hicpp-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
        }
        if (file < 0) {
            return errno;
        }
        close(file);
        return 0;
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseCreateJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseCreateJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t parentId = 0;
    std::string name;
    fuse_file_info fileInfo {};
    mode_t mode = 0;
    uid_t uid = 0;
    gid_t gid = 0;
    reader >> request;
    reader >> parentId;
    reader >> name;
    reader >> fileInfo;
    reader >> mode;
    reader >> uid;
    reader >> gid;

    TRACER() << "Execute"
             << " request: " << request
             << " name: " << name
             << " mode: " << mode
             << " flags: " << fileInfo.flags;

    Leaf& parent = GetLeaf(parentId, fileTree);
    const std::filesystem::path path = parent.GetFullPath() / name;

    writer << MessageType::ResponseCreate;
    writer << request;
    writer << parentId;
    writer << name;

    bool created = false;
    if (const int error = CreateFile(path, fileInfo.flags, mode, created); error != 0) {
        writer << error;
        return {};
    }
    if (created) {
        SetCreatorAttributes(path, mode, uid, gid);
    }

    auto file = std::make_unique<FileSystem::NativeFile>(path);
    file->Open(fileInfo.flags & O_ACCMODE); // NOLINT(hicpp-signed-bitwise)
    // After the last change to the file: see OwnChanges.
    fileTree.GetOwnChanges().Add(path);
    if (!file->IsOpened()) {
        writer << errno;
        return {};
    }

    const Leaf* const leaf = WriteEntry(writer, parent, name, created);
    if (leaf == nullptr) {
        return {};
    }
    // The open handle holds its own reference; ResponseReleaseJob drops it.
    leaf->AddRef();
    writer << fileInfo;
    auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file));
    leaf->NoteOpened(handle);
    const auto remoteFile = fileTree.GetRemoteFileHandleRegistry().Register(std::move(handle));
    writer << remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
