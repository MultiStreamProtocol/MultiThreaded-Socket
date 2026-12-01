#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <utility>

#include "FileHandle.hpp"
#include "FileSystem/ResponseReadFileJob.hpp"
#include "FileSystem/ResponseReleaseDirJob.hpp"
#include "FileSystem/ResponseReleaseJob.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "NativeFile.hpp"
#include "Packet.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"

namespace {

using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::NativeFile;
using FastTransport::FileSystem::RemoteFileHandle;
using FastTransport::FileSystem::RemoteFileHandleRegistry;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::Packet;

IPacket::List MakeFreePackets(int count)
{
    IPacket::List packets;
    for (int i = 0; i < count; i++) {
        packets.push_back(std::make_unique<Packet>(1500));
    }
    return packets;
}

std::shared_ptr<RemoteFileHandle> MakeHandle()
{
    return std::make_shared<RemoteFileHandle>();
}

// Opens `path` as a server-side RemoteFileHandle, the way ResponseOpenJob does.
std::shared_ptr<RemoteFileHandle> OpenHandle(const std::filesystem::path& path)
{
    auto file = std::make_unique<NativeFile>(path);
    file->Open();
    EXPECT_TRUE(file->IsOpened()) << path;
    auto handle = std::make_shared<RemoteFileHandle>();
    handle->file2 = std::move(file);
    return handle;
}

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

std::uint64_t InodeOf(const Leaf& leaf)
{
    // Server-side inode on the wire is the Leaf address (see ResponseFuseNetworkJob::GetINode).
    return reinterpret_cast<std::uint64_t>(&leaf); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

MessageReader EncodeRelease(std::uint64_t inode, RemoteFileId remoteFile, const FileHandle* handle)
{
    MessageWriter writer(MakeFreePackets(4));
    writer << static_cast<fuse_req_t>(nullptr);
    writer << inode;
    writer << remoteFile;
    writer << handle;
    return MessageReader(writer.GetWritedPackets());
}

struct ReleaseReply {
    MessageType type { MessageType::None };
    int error { -1 };
    const FileHandle* handle { nullptr };
} __attribute__((aligned(16)));

template <class Job>
ReleaseReply RunRelease(FileTree& tree, std::uint64_t inode, RemoteFileId remoteFile, const FileHandle* handle)
{
    Job job;
    job.InitReader(EncodeRelease(inode, remoteFile, handle));

    MessageWriter writer(MakeFreePackets(4));
    const std::stop_source stopSource;
    job.ExecuteResponse(stopSource.get_token(), writer, tree);

    MessageReader reader(writer.GetWritedPackets());
    ReleaseReply reply;
    fuse_req_t request = nullptr;
    reader >> reply.type;
    reader >> request;
    reader >> reply.error;
    reader >> reply.handle;
    return reply;
}

} // namespace

TEST(RemoteFileHandleRegistryTest, IdsAreNeverReused)
{
    RemoteFileHandleRegistry registry;

    auto first = MakeHandle();
    const auto firstId = registry.Register(first);
    EXPECT_NE(firstId, RemoteFileId::Invalid);
    EXPECT_EQ(registry.Take(firstId), first);
    first.reset();

    // Even if the allocator hands the freed handle's address to the next
    // Register, the old ID must not resolve to the new handle.
    auto second = MakeHandle();
    const auto secondId = registry.Register(second);
    EXPECT_NE(secondId, firstId);
    EXPECT_EQ(registry.Acquire(firstId), nullptr);
    EXPECT_EQ(registry.Take(firstId), nullptr);
    EXPECT_EQ(registry.Acquire(secondId), second);
}

TEST(RemoteFileHandleRegistryTest, TakeTwiceReturnsNull)
{
    RemoteFileHandleRegistry registry;
    auto handle = MakeHandle();
    const auto handleId = registry.Register(handle);

    EXPECT_EQ(registry.Take(handleId), handle);
    EXPECT_EQ(registry.Take(handleId), nullptr);
    EXPECT_EQ(registry.Take(RemoteFileId::Invalid), nullptr);
    EXPECT_EQ(registry.Acquire(RemoteFileId::Invalid), nullptr);
}

TEST(RemoteFileHandleRegistryTest, AcquiredHandleOutlivesTake)
{
    RemoteFileHandleRegistry registry;
    const auto handleId = registry.Register(MakeHandle());

    auto inFlight = registry.Acquire(handleId);
    ASSERT_NE(inFlight, nullptr);
    auto owner = registry.Take(handleId);
    owner.reset();
    EXPECT_EQ(inFlight.use_count(), 1); // the in-flight Read keeps it alive
}

TEST(RemoteFileHandleRegistryTest, FileTreeMoveConstructKeepsHandles)
{
    FileTree source("/tmp/test", "/tmp/test/cache");
    auto handle = MakeHandle();
    const auto handleId = source.GetRemoteFileHandleRegistry().Register(handle);

    FileTree moved(std::move(source));
    EXPECT_EQ(moved.GetRemoteFileHandleRegistry().Acquire(handleId), handle);
    EXPECT_EQ(moved.GetRemoteFileHandleRegistry().Take(handleId), handle);
}

TEST(RemoteFileHandleRegistryTest, FileTreeMoveAssignKeepsHandles)
{
    FileTree source("/tmp/test", "/tmp/test/cache");
    auto handle = MakeHandle();
    const auto handleId = source.GetRemoteFileHandleRegistry().Register(handle);

    FileTree target("/tmp/other", "/tmp/other/cache");
    target = std::move(source);
    EXPECT_EQ(target.GetRemoteFileHandleRegistry().Acquire(handleId), handle);
}

// A Read that was queued for file A before A was released must not read file
// B, even if B was opened afterwards (previously B could reuse A's address,
// which was also its wire ID).
TEST(RemoteFileHandleRegistryTest, StaleReadAfterReleaseGetsEbadf)
{
    const TempDir dir;
    const auto pathA = dir.WriteFile("a.bin", std::string(4096, 'A'));
    const auto pathB = dir.WriteFile("b.bin", std::string(4096, 'B'));

    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    auto& registry = tree.GetRemoteFileHandleRegistry();

    const auto idA = registry.Register(OpenHandle(pathA));
    registry.Take(idA).reset(); // Release of A
    const auto idB = registry.Register(OpenHandle(pathB));
    ASSERT_NE(idA, idB);

    constexpr std::size_t ReadSize = 4096;
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr);
    request << static_cast<fuse_ino_t>(2);
    request << ReadSize;
    request << static_cast<off_t>(0);
    request << static_cast<off_t>(0);
    request << idA;

    FastTransport::TaskQueue::ResponseReadFileJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));

    MessageWriter writer(MakeFreePackets(1100));
    const std::stop_source stopSource;
    job.ExecuteResponse(stopSource.get_token(), writer, tree);

    MessageReader reader(writer.GetWritedPackets());
    MessageType type = MessageType::None;
    fuse_req_t replyRequest = nullptr;
    fuse_ino_t inode = 0;
    std::size_t size = 0;
    off_t offset = 0;
    off_t skipped = 0;
    int error = 0;
    reader >> type >> replyRequest >> inode >> size >> offset >> skipped >> error;
    EXPECT_EQ(type, MessageType::ResponseRead);
    EXPECT_EQ(error, EBADF);

    registry.Take(idB).reset();
}

TEST(RemoteFileHandleRegistryTest, DuplicateReleaseRepliesEbadf)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file.bin", "data");

    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    Leaf& leaf = tree.GetRoot().AddChild("file.bin", std::filesystem::file_type::regular, 4);
    leaf.AddRef(); // one ref per Release (each Release drops one)
    leaf.AddRef();

    const auto handleId = tree.GetRemoteFileHandleRegistry().Register(OpenHandle(path));
    const auto* clientHandle = reinterpret_cast<const FileHandle*>(0x1234); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    const auto first = RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), handleId, clientHandle);
    EXPECT_EQ(first.type, MessageType::ResponseRelease);
    EXPECT_EQ(first.error, 0);
    EXPECT_EQ(first.handle, clientHandle);

    const auto second = RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), handleId, clientHandle);
    EXPECT_EQ(second.error, EBADF);
    EXPECT_EQ(second.handle, clientHandle); // client still gets its handle back to free it
}

TEST(RemoteFileHandleRegistryTest, DuplicateReleaseDirRepliesEbadf)
{
    const TempDir dir;
    std::filesystem::create_directories(dir.Path() / "sub");

    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    Leaf& leaf = tree.GetRoot().AddChild("sub", std::filesystem::file_type::directory, 0);
    leaf.AddRef();
    leaf.AddRef();

    const auto handleId = tree.GetRemoteFileHandleRegistry().Register(OpenHandle(dir.Path() / "sub"));
    const auto* clientHandle = reinterpret_cast<const FileHandle*>(0x5678); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    const auto first = RunRelease<FastTransport::TaskQueue::ResponseReleaseDirJob>(tree, InodeOf(leaf), handleId, clientHandle);
    EXPECT_EQ(first.type, MessageType::ResponseReleaseDir);
    EXPECT_EQ(first.error, 0);

    // Previously this dereferenced the freed handle through the raw wire pointer.
    const auto second = RunRelease<FastTransport::TaskQueue::ResponseReleaseDirJob>(tree, InodeOf(leaf), handleId, clientHandle);
    EXPECT_EQ(second.error, EBADF);
    EXPECT_EQ(second.handle, clientHandle);
}

#endif // __linux__
