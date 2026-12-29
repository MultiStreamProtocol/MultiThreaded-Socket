#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstddef>
#include <filesystem>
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
#include "HeaderTypes.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"
#include "ServerJobHelpers.hpp"
#include "TestPacketSize.hpp"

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
using FastTransport::Test::InodeOf;
using FastTransport::Test::MakeFreePackets;
using FastTransport::Test::MakeHandle;
using FastTransport::Test::RunRelease;
using FastTransport::Test::TempDir;

namespace {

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
    const auto second = MakeHandle();
    const auto secondId = registry.Register(second);
    EXPECT_NE(secondId, firstId);
    EXPECT_EQ(registry.Acquire(firstId), nullptr);
    EXPECT_EQ(registry.Take(firstId), nullptr);
    EXPECT_EQ(registry.Acquire(secondId), second);
}

TEST(RemoteFileHandleRegistryTest, TakeTwiceReturnsNull)
{
    RemoteFileHandleRegistry registry;
    const auto handle = MakeHandle();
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

    const auto inFlight = registry.Acquire(handleId);
    ASSERT_NE(inFlight, nullptr);
    auto owner = registry.Take(handleId);
    owner.reset();
    EXPECT_EQ(inFlight.use_count(), 1); // the in-flight Read keeps it alive
}

TEST(RemoteFileHandleRegistryTest, FileTreeMoveConstructKeepsHandles)
{
    FileTree source("/tmp/test", "/tmp/test/cache");
    const auto handle = MakeHandle();
    const auto handleId = source.GetServerFiles().GetRemoteFileHandleRegistry().Register(handle);

    FileTree moved(std::move(source));
    EXPECT_EQ(moved.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(handleId), handle);
    EXPECT_EQ(moved.GetServerFiles().GetRemoteFileHandleRegistry().Take(handleId), handle);
}

TEST(RemoteFileHandleRegistryTest, FileTreeMoveAssignKeepsHandles)
{
    FileTree source("/tmp/test", "/tmp/test/cache");
    const auto handle = MakeHandle();
    const auto handleId = source.GetServerFiles().GetRemoteFileHandleRegistry().Register(handle);

    FileTree target("/tmp/other", "/tmp/other/cache");
    target = std::move(source);
    EXPECT_EQ(target.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(handleId), handle);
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
    auto& registry = tree.GetServerFiles().GetRemoteFileHandleRegistry();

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
    job.ReadRequest();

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
    RemoteFileId replyFile = RemoteFileId::Invalid;
    int error = 0;
    reader >> type >> replyRequest >> inode >> size >> offset >> skipped >> replyFile >> error;
    EXPECT_EQ(type, MessageType::ResponseRead);
    EXPECT_EQ(replyFile, idA);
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

    const auto handleId = tree.GetServerFiles().GetRemoteFileHandleRegistry().Register(OpenHandle(path));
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

    const auto handleId = tree.GetServerFiles().GetRemoteFileHandleRegistry().Register(OpenHandle(dir.Path() / "sub"));
    const auto* clientHandle = reinterpret_cast<const FileHandle*>(0x5678); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    const auto first = RunRelease<FastTransport::TaskQueue::ResponseReleaseDirJob>(tree, InodeOf(leaf), handleId, clientHandle);
    EXPECT_EQ(first.type, MessageType::ResponseReleaseDir);
    EXPECT_EQ(first.error, 0);

    // Previously this dereferenced the freed handle through the raw wire pointer.
    const auto second = RunRelease<FastTransport::TaskQueue::ResponseReleaseDirJob>(tree, InodeOf(leaf), handleId, clientHandle);
    EXPECT_EQ(second.error, EBADF);
    EXPECT_EQ(second.handle, clientHandle);
}

namespace {

struct ReadReply {
    int error { 0 };
    std::size_t packetCount { 0 };
    std::size_t dataPackets { 0 }; // packets of data in a successful reply
    std::size_t packetsNeeded { 0 }; // those the job waits for before it runs
    RemoteFileId remoteFile { RemoteFileId::Invalid }; // handle the reply names
    RemoteFileId requestedFile { RemoteFileId::Invalid }; // handle the request used
} __attribute__((aligned(64)));

// Runs a block read of `path` the way the server does and returns the reply
// error plus how many of the writer's packets came back (sent + returned).
ReadReply RunBlockRead(const std::filesystem::path& root, const std::filesystem::path& path, std::size_t writerPackets, off_t skippedBytes)
{
    FileTree tree(std::filesystem::path(root), root / "cache");
    auto& registry = tree.GetServerFiles().GetRemoteFileHandleRegistry();
    const auto handleId = registry.Register(OpenHandle(path));

    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr);
    request << static_cast<fuse_ino_t>(2);
    request << static_cast<std::size_t>(Leaf::BlockSize);
    request << static_cast<off_t>(0);
    request << skippedBytes;
    request << handleId;

    FastTransport::TaskQueue::ResponseReadFileJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    job.ReadRequest();

    MessageWriter writer(MakeFreePackets(static_cast<int>(writerPackets)));
    const std::stop_source stopSource;
    errno = 0;
    const IPacket::List unused = job.ExecuteResponse(stopSource.get_token(), writer, tree);

    ReadReply reply;
    reply.packetsNeeded = job.GetWriterPacketsNeeded(FastTransport::Test::PayloadSize());
    reply.packetCount = unused.size();
    MessageReader reader(writer.GetWritedPackets());
    MessageType type = MessageType::None;
    fuse_req_t replyRequest = nullptr;
    fuse_ino_t inode = 0;
    std::size_t size = 0;
    off_t offset = 0;
    off_t skipped = 0;
    reader >> type >> replyRequest >> inode >> size >> offset >> skipped >> reply.remoteFile >> reply.error;
    if (reply.error == 0) {
        IPacket::List data;
        reader >> data;
        reply.dataPackets = data.size();
        reply.packetCount += data.size();
    }
    reply.packetCount += reader.GetPackets().size() + writer.GetPackets().size();
    reply.requestedFile = handleId;

    registry.Take(handleId).reset();
    return reply;
}

} // namespace

// The end of a block: it waits for no more packets than it sends.
TEST(RemoteFileHandleRegistryTest, ReadOfAPartTakesPacketsForThePart)
{
    const TempDir dir;
    const auto path = dir.Path() / "file";
    std::ofstream(path) << std::string(static_cast<std::size_t>(Leaf::BlockSize), 'x');
    const std::size_t DataPackets = FastTransport::Protocol::CountPackets(4096, FastTransport::Test::PayloadSize());
    const auto reply = RunBlockRead(dir.Path(), path, DataPackets + 2, Leaf::BlockSize - 4096);
    EXPECT_EQ(reply.error, 0);
    EXPECT_EQ(reply.dataPackets, DataPackets);
    EXPECT_EQ(reply.packetsNeeded, 1 + DataPackets);
}

// A failed preadv used to `return {}`, destroying the ~1000 data packets taken
// from the send pool. A few such reads shrink the pool below the 1100 packets
// ScheduleResponseDiskJob waits for, and every later read blocks forever.
TEST(RemoteFileHandleRegistryTest, FailedReadReturnsAllPackets)
{
    const TempDir dir;
    const auto subdir = dir.Path() / "subdir";
    std::filesystem::create_directories(subdir);

    constexpr std::size_t WriterPackets = 1100;
    const auto reply = RunBlockRead(dir.Path(), subdir, WriterPackets, 0); // preadv on a directory: EISDIR
    EXPECT_EQ(reply.error, EISDIR);
    EXPECT_EQ(reply.packetCount, WriterPackets);
}

// Reading at EOF (the file shrank on the server since the client learned its
// size) is not an error: it is a successful read of 0 bytes. It used to be
// reported as EIO, which the client passed on to every read waiting for the
// block, so applications got an I/O error instead of EOF. All packets must
// still come back.
TEST(RemoteFileHandleRegistryTest, ReadAtEofRepliesZeroBytes)
{
    const TempDir dir;
    const auto path = dir.WriteFile("empty.bin", "");

    constexpr std::size_t WriterPackets = 1100;
    const auto reply = RunBlockRead(dir.Path(), path, WriterPackets, 0);
    EXPECT_EQ(reply.error, 0);
    EXPECT_EQ(reply.dataPackets, 0U);
    EXPECT_EQ(reply.packetCount, WriterPackets);
}

// The reply names the handle the read used. On EBADF the client retries the
// reads waiting for the block, each with its own handle; a read whose handle is
// the one that just failed would retry forever, so the client must be able to
// tell them apart.
TEST(RemoteFileHandleRegistryTest, ReadReplyNamesTheHandle)
{
    const TempDir dir;
    const auto path = dir.WriteFile("data.bin", std::string(4096, 'x'));

    const auto reply = RunBlockRead(dir.Path(), path, 1100, 0);
    EXPECT_EQ(reply.error, 0);
    EXPECT_NE(reply.remoteFile, RemoteFileId::Invalid);
    EXPECT_EQ(reply.remoteFile, reply.requestedFile);
}

// With too few send packets GetDataPackets returns an empty list and the job
// called front() on it (UB). It must reply with an error and hand everything back.
TEST(RemoteFileHandleRegistryTest, ReadWithoutDataPacketsRepliesError)
{
    const TempDir dir;
    const auto path = dir.WriteFile("data.bin", std::string(4096, 'x'));

    constexpr std::size_t WriterPackets = 1; // header only, nothing left for data
    const auto reply = RunBlockRead(dir.Path(), path, WriterPackets, 0);
    EXPECT_NE(reply.error, 0);
    EXPECT_EQ(reply.packetCount, WriterPackets);
}

// Regression: the server took 1100 send packets for every read, whatever its
// size. With 128 KiB blocks most went back through the main queue, behind a
// read waiting there for free packets: the server deadlocked
// (RemoteFileSystemTest.ParallelListAndReadFiles hung).
TEST(RemoteFileHandleRegistryTest, ReadNeedsOnlyThePacketsOfItsBlock)
{
    const TempDir dir;
    const auto path = dir.WriteFile("data.bin", std::string(static_cast<std::size_t>(Leaf::BlockSize), 'x'));

    const std::size_t DataPackets = FastTransport::Protocol::CountPackets(static_cast<std::size_t>(Leaf::BlockSize), FastTransport::Test::PayloadSize());
    const auto reply = RunBlockRead(dir.Path(), path, 1 + DataPackets, 0);
    EXPECT_EQ(reply.error, 0);
    EXPECT_EQ(reply.dataPackets, DataPackets);
}

TEST(RemoteFileHandleRegistryTest, ReadWithTooFewDataPacketsRepliesError)
{
    const TempDir dir;
    const auto path = dir.WriteFile("data.bin", std::string(static_cast<std::size_t>(Leaf::BlockSize), 'x'));

    constexpr std::size_t WriterPackets = 3; // header and two packets of data
    const auto reply = RunBlockRead(dir.Path(), path, WriterPackets, 0);
    EXPECT_NE(reply.error, 0);
    EXPECT_EQ(reply.packetCount, WriterPackets);
}

TEST(RemoteFileHandleRegistryTest, ClientIdsAreChecked)
{
    RemoteFileHandleRegistry registry;
    const auto clientId = static_cast<RemoteFileId>(FastTransport::FileSystem::ClientFileIdBit | 1U); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    const auto handle = MakeHandle();
    EXPECT_TRUE(registry.RegisterAs(clientId, handle));
    EXPECT_EQ(registry.Acquire(clientId), handle);
    EXPECT_FALSE(registry.RegisterAs(clientId, MakeHandle())) << "in use";
    EXPECT_EQ(registry.Acquire(clientId), handle);
    EXPECT_FALSE(registry.RegisterAs(RemoteFileId::Invalid, MakeHandle()));
    EXPECT_FALSE(registry.RegisterAs(static_cast<RemoteFileId>(100), MakeHandle())) << "the server's own range"; // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    EXPECT_NE(registry.Register(MakeHandle()), clientId);
}

#endif // __linux__
