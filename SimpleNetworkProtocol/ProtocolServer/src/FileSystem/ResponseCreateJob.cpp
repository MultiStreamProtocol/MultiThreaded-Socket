#include "ResponseCreateJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

#include "EntryName.hpp"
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
        const int openFlags = O_CREAT | O_RDONLY | O_CLOEXEC | O_NOFOLLOW | (flags & O_TRUNC); // NOLINT(bugprone-signed-bitwise)
        created = true;
        int file = open(path.c_str(), openFlags | O_EXCL, mode & PermissionBits); // NOLINT(bugprone-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
        if (file < 0 && errno == EEXIST && (flags & O_EXCL) == 0) { // NOLINT(bugprone-signed-bitwise)
            created = false;
            file = open(path.c_str(), openFlags, mode & PermissionBits); // NOLINT(bugprone-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
        }
        if (file < 0) {
            return errno;
        }
        close(file);
        return 0;
    }

    // The client did not wait: what the application does with the file fails
    // with the reason.
    void RegisterRefused(FileSystem::RemoteFileHandleRegistry& registry, FileSystem::RemoteFileId remoteFile, std::unique_ptr<FileSystem::NativeFile> file, int error)
    {
        if (!registry.RegisterAs(remoteFile, std::make_shared<FileSystem::RemoteFileHandle>(std::move(file), error))) {
            LOGGER() << "[ResponseCreateJob] " << "the client sent a wrong ID for a file: " << remoteFile;
        }
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseCreateJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseCreateJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t parentId = 0;
    std::string name;
    std::int32_t clientFlags = 0;
    mode_t mode = 0;
    uid_t uid = 0;
    gid_t gid = 0;
    reader >> requestId;
    reader >> parentId;
    reader >> name;
    reader >> clientFlags;
    reader >> mode;
    reader >> uid;
    reader >> gid;
    // Chosen by the client; 0 and Invalid if it leaves that to the server.
    std::uint64_t newInode = 0;
    auto remoteFile = FileSystem::RemoteFileId::Invalid;
    timespec mtime {};
    reader >> newInode;
    reader >> remoteFile;
    reader >> mtime;
    // The client told the application already that the file is there.
    const bool clientWaits = requestId != NoWaitingRequest;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name
             << " mode: " << mode
             << " flags: " << clientFlags;

    Leaf& parent = GetLeaf(parentId, fileTree);
    const std::filesystem::path path = parent.GetFullPath() / name;

    writer << MessageType::ResponseCreate;
    writer << requestId;
    writer << parentId;
    writer << name;

    auto& registry = fileTree.GetServerFiles().GetRemoteFileHandleRegistry();
    // Before IsDone: whether a request is repeated is the client's word.
    if (const int error = reader.IsBad() ? EIO : CheckEntryName(name); error != 0) {
        writer << SetResult(error);
        if (!clientWaits && !IsDone()) {
            RegisterRefused(registry, remoteFile, std::make_unique<FileSystem::NativeFile>(path), error);
        }
        return {};
    }

    if (IsDone()) {
        const auto known = clientWaits ? nullptr : fileTree.GetServerFiles().FindIssuedLeaf(newInode);
        if (const int error = GetDoneResult(); error != 0 || (!clientWaits && known == nullptr && !(IsDoneEarly() && std::filesystem::exists(path)))) {
            // ENOENT: removed again since.
            writer << (error != 0 ? error : ENOENT);
            return {};
        }
        if (known != nullptr) {
            WriteKnownEntry(writer, *known);
            writer << remoteFile;
            return {};
        }
    }

    int flags = clientFlags;
    if (IsDone() || MayBeDone() || !clientWaits) {
        flags &= ~O_EXCL; // NOLINT(bugprone-signed-bitwise)
    }
    if (!clientWaits) {
        // Of a file someone else created meanwhile the client changes only what
        // it writes.
        flags &= ~O_TRUNC; // NOLINT(bugprone-signed-bitwise)
    }
    bool created = false;
    int error = CreateFile(path, flags, mode, created);
    if (!created && error == 0 && !clientWaits && !MayBeDone() && !IsDone()) {
        LOGGER() << "[ResponseCreateJob] " << "conflict: created by the client and by someone else: " << path;
    }
    auto file = std::make_unique<FileSystem::NativeFile>(path);
    if (error == 0) {
        // Before the mode is set: it may forbid what this open may do.
        file->Open((clientFlags & O_ACCMODE) | O_NOFOLLOW); // NOLINT(bugprone-signed-bitwise)
        error = file->IsOpened() ? 0 : errno;
        if (created || MayBeDone()) {
            SetCreatorAttributes(path, mode, uid, gid, mtime);
        }
        // After the last change to the file: see OwnChanges.
        fileTree.GetServerFiles().GetOwnChanges().Add(path);
    }
    if (SetResult(error) != 0) {
        writer << error;
        if (!clientWaits) {
            RegisterRefused(registry, remoteFile, std::move(file), error);
        }
        return {};
    }

    const Leaf* const leaf = WriteEntry(writer, parent, name, created, newInode);
    if (leaf == nullptr) {
        return {};
    }
    // The open handle holds its own reference; ResponseReleaseJob drops it.
    leaf->AddRef();
    auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file));
    leaf->Server().NoteOpened(handle);
    if (remoteFile == FileSystem::RemoteFileId::Invalid) {
        remoteFile = registry.Register(std::move(handle));
    } else if (!registry.RegisterAs(remoteFile, std::move(handle))) {
        LOGGER() << "[ResponseCreateJob] " << "the client sent a wrong ID for a file: " << remoteFile;
    }
    writer << remoteFile;

    return {};
}

} // namespace FastTransport::TaskQueue
