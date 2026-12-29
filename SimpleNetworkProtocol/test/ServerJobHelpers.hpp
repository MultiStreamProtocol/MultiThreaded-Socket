#pragma once

#ifdef __linux__

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <unistd.h>

#include "FileHandle.hpp"
#include "FileSystem/ResponseDiskJob.hpp"
#include "FileSystem/ResponseFuseNetworkJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::Test {

Protocol::IPacket::List MakeFreePackets(int count);

std::shared_ptr<FileSystem::RemoteFileHandle> MakeHandle();

class TempDir {
public:
    TempDir()
        : _path(std::filesystem::temp_directory_path() / ("remote_file_handle_test_" + std::to_string(::getpid())))
    {
        std::filesystem::create_directories(_path);
    }
    TempDir(const TempDir&) = delete;
    TempDir(TempDir&&) = delete;
    TempDir& operator=(const TempDir&) = delete;
    TempDir& operator=(TempDir&&) = delete;
    ~TempDir()
    {
        std::error_code error;
        std::filesystem::remove_all(_path, error);
    }

    [[nodiscard]] const std::filesystem::path& Path() const { return _path; }

    [[nodiscard]] std::filesystem::path WriteFile(const std::string& name, const std::string& content) const
    {
        auto path = _path / name;
        std::ofstream(path, std::ios::binary) << content;
        return path;
    }

private:
    std::filesystem::path _path;
};

Protocol::MessageReader EncodeRelease(std::uint64_t inode, FileSystem::RemoteFileId remoteFile, const FileSystem::FileHandle* handle);

struct ReleaseReply {
    MessageType type { MessageType::None };
    int error { -1 };
    const FileSystem::FileHandle* handle { nullptr };
} __attribute__((aligned(16)));

template <class Job>
ReleaseReply RunRelease(FileSystem::FileTree& tree, std::uint64_t inode, FileSystem::RemoteFileId remoteFile, const FileSystem::FileHandle* handle)
{
    Job job;
    job.InitReader(EncodeRelease(inode, remoteFile, handle));

    Protocol::MessageWriter writer(MakeFreePackets(4));
    const std::stop_source stopSource;
    job.ExecuteResponse(stopSource.get_token(), writer, tree);

    Protocol::MessageReader reader(writer.GetWritedPackets());
    ReleaseReply reply;
    fuse_req_t request = nullptr;
    reader >> reply.type;
    reader >> request;
    reader >> reply.error;
    reader >> reply.handle;
    return reply;
}

inline constexpr auto ClientFile = static_cast<FileSystem::RemoteFileId>(FastTransport::FileSystem::ClientFileIdBit | 5U); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)

// The client opens `leaf` as `remoteFile`. Returns the server's answer.
Protocol::IPacket::List RunOpen(FileSystem::FileTree& tree, const FileSystem::Leaf& leaf, int flags, FileSystem::RemoteFileId remoteFile);

// The error in the reply to a write, after its type and ID.
int RunWrite(FileSystem::FileTree& tree, FileSystem::RemoteFileId remoteFile);
int RunWriteByUser(FileSystem::FileTree& tree, FileSystem::RemoteFileId remoteFile);
// 10 bytes at `offset`. Sets what the job leaves to do afterwards.
int RunWriteAt(FileSystem::FileTree& tree, FileSystem::RemoteFileId remoteFile, off_t offset, TaskQueue::ResponseDiskJob::FollowUp& followUp);

int RunFsync(FileSystem::FileTree& tree, FileSystem::RemoteFileId remoteFile);

template <class Job>
Protocol::IPacket::List RunJob(FileSystem::FileTree& tree, Protocol::MessageWriter& request, int replyPackets)
{
    Job job;
    job.InitReader(Protocol::MessageReader(request.GetWritedPackets()));
    Protocol::MessageWriter writer(MakeFreePackets(replyPackets));
    job.ExecuteResponse({}, writer, tree);
    return writer.GetWritedPackets();
}

template <class Job>
Protocol::IPacket::List RunJob(FileSystem::FileTree& tree, Protocol::MessageWriter& request)
{
    return RunJob<Job>(tree, request, 4);
}

using Repeat = FastTransport::TaskQueue::ResponseFuseNetworkJob::Repeat;

} // namespace FastTransport::Test

#endif // __linux__
