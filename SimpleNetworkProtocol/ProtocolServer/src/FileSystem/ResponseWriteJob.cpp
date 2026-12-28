#include "ResponseWriteJob.hpp"
#include <Tracy.hpp>

#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <stop_token>
#include <sys/stat.h>
#include <sys/types.h>

#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseWriteJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {

    // The server may run as root, and then its kernel keeps them.
    void DropSpecialBits(int file)
    {
        struct stat status {};
        if (fstat(file, &status) != 0) {
            return;
        }
        // Without the right to execute, set-group-ID means something else.
        const mode_t dropped = (status.st_mode & S_IXGRP) != 0 ? S_ISUID | S_ISGID : S_ISUID; // NOLINT(bugprone-signed-bitwise)
        constexpr mode_t Bits = 07777;
        if ((status.st_mode & dropped) != 0 && fchmod(file, status.st_mode & Bits & ~dropped) != 0) {
            LOGGER() << "[ResponseWriteJob] " << "cannot drop the set-user-ID bits, errno: " << errno;
        }
    }

} // namespace

ResponseFuseNetworkJob::Message ResponseWriteJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseWriteJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t writeId = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    off_t offset = 0;
    timespec mtime {};
    std::uint8_t byUser = 0;
    reader >> writeId;
    reader >> remoteFile;
    reader >> offset;
    reader >> mtime;
    reader >> byUser;
    // It goes to the file from the packets.
    const auto data = reader.ReadParts();

    TRACER() << "Execute"
             << " write: " << writeId
             << " remoteFile: " << remoteFile
             << " offset: " << offset
             << " size: " << data.Size();

    writer << MessageType::ResponseWrite;
    writer << writeId;
    if (reader.IsBad()) {
        writer << SetResult(EIO);
        return {};
    }

    const auto handleOwner = fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(remoteFile);
    const auto* file = handleOwner != nullptr ? dynamic_cast<const FileSystem::NativeFile*>(handleOwner->file2.get()) : nullptr;
    if (file == nullptr) {
        TRACER() << "unknown handle " << remoteFile << ", replying EBADF";
        writer << SetResult(EBADF);
        return {};
    }

    if (handleOwner->openError != 0) {
        writer << SetResult(handleOwner->openError);
        return {};
    }

    int error = 0;
    if (IsDone()) {
        error = GetDoneResult();
    } else {
        // The main queue may see the events of the write before Add.
        fileTree.GetServerFiles().GetOwnChanges().Begin(file->GetPath());
        error = SetResult(file->Write(data, offset));
        if (error == 0 && byUser != 0) {
            DropSpecialBits(file->GetHandle());
        }
        // The client shows the time of its write at once. A server that does not
        // own the file cannot set it: then the answer brings its own.
        const std::array<timespec, 2> times { timespec { .tv_sec = 0, .tv_nsec = UTIME_OMIT }, mtime };
        if (error == 0 && mtime.tv_sec != 0) {
            (void)futimens(file->GetHandle(), times.data());
        }
        fileTree.GetServerFiles().GetOwnChanges().Add(file->GetPath());
    }
    struct stat stbuf {};
    if (error == 0 && fstat(file->GetHandle(), &stbuf) != 0) {
        error = errno;
    }
    writer << error;
    if (error == 0) {
        writer << stbuf.st_size;
        // Lets the client tell its own changes from others' (ClientMetadata::NoteServerMtime).
        writer << stbuf.st_mtim;
    }

    return {};
}

} // namespace FastTransport::TaskQueue
