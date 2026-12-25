#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <sys/xattr.h>
#include <utility>
#include <vector>

#include "FileHandle.hpp"
#include "FileSystem/ResponseCreateJob.hpp"
#include "FileSystem/ResponseFsyncJob.hpp"
#include "FileSystem/ResponseGetAttrJob.hpp"
#include "FileSystem/ResponseGetXattrJob.hpp"
#include "FileSystem/ResponseLookupJob.hpp"
#include "FileSystem/ResponseOpenJob.hpp"
#include "FileSystem/ResponseReadFileJob.hpp"
#include "FileSystem/ResponseReclaimLeavesJob.hpp"
#include "FileSystem/ResponseReleaseDirJob.hpp"
#include "FileSystem/ResponseReleaseJob.hpp"
#include "FileSystem/ResponseSetXattrJob.hpp"
#include "FileSystem/ResponseWriteJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "NativeFile.hpp"
#include "OwnChanges.hpp"
#include "Packet.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"
#include "RequestProgress.hpp"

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
    // Until the server issues an ID (FileTree::IssueServerInode) it finds the Leaf by its address.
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
    const auto handleId = source.GetRemoteFileHandleRegistry().Register(handle);

    FileTree moved(std::move(source));
    EXPECT_EQ(moved.GetRemoteFileHandleRegistry().Acquire(handleId), handle);
    EXPECT_EQ(moved.GetRemoteFileHandleRegistry().Take(handleId), handle);
}

TEST(RemoteFileHandleRegistryTest, FileTreeMoveAssignKeepsHandles)
{
    FileTree source("/tmp/test", "/tmp/test/cache");
    const auto handle = MakeHandle();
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

namespace {

struct ReadReply {
    int error { 0 };
    std::size_t packetCount { 0 };
    std::size_t dataPackets { 0 }; // packets of data in a successful reply
    RemoteFileId remoteFile { RemoteFileId::Invalid }; // handle the reply names
    RemoteFileId requestedFile { RemoteFileId::Invalid }; // handle the request used
} __attribute__((aligned(64)));

// Runs a block read of `path` the way the server does and returns the reply
// error plus how many of the writer's packets came back (sent + returned).
ReadReply RunBlockRead(const std::filesystem::path& root, const std::filesystem::path& path, std::size_t writerPackets)
{
    FileTree tree(std::filesystem::path(root), root / "cache");
    auto& registry = tree.GetRemoteFileHandleRegistry();
    const auto handleId = registry.Register(OpenHandle(path));

    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr);
    request << static_cast<fuse_ino_t>(2);
    request << static_cast<std::size_t>(Leaf::BlockSize);
    request << static_cast<off_t>(0);
    request << static_cast<off_t>(0);
    request << handleId;

    FastTransport::TaskQueue::ResponseReadFileJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    job.ReadRequest();

    MessageWriter writer(MakeFreePackets(static_cast<int>(writerPackets)));
    const std::stop_source stopSource;
    errno = 0;
    const IPacket::List unused = job.ExecuteResponse(stopSource.get_token(), writer, tree);

    ReadReply reply;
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

// A failed preadv used to `return {}`, destroying the ~1000 data packets taken
// from the send pool. A few such reads shrink the pool below the 1100 packets
// ScheduleResponseDiskJob waits for, and every later read blocks forever.
TEST(RemoteFileHandleRegistryTest, FailedReadReturnsAllPackets)
{
    const TempDir dir;
    const auto subdir = dir.Path() / "subdir";
    std::filesystem::create_directories(subdir);

    constexpr std::size_t WriterPackets = 1100;
    const auto reply = RunBlockRead(dir.Path(), subdir, WriterPackets); // preadv on a directory: EISDIR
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
    const auto reply = RunBlockRead(dir.Path(), path, WriterPackets);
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

    const auto reply = RunBlockRead(dir.Path(), path, 1100);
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
    const auto reply = RunBlockRead(dir.Path(), path, WriterPackets);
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

    constexpr std::size_t DataPackets = (static_cast<std::size_t>(Leaf::BlockSize) + FastTransport::Protocol::MaxPayloadSize - 1) / FastTransport::Protocol::MaxPayloadSize;
    const auto reply = RunBlockRead(dir.Path(), path, 1 + DataPackets);
    EXPECT_EQ(reply.error, 0);
    EXPECT_EQ(reply.dataPackets, DataPackets);
}

TEST(RemoteFileHandleRegistryTest, ReadWithTooFewDataPacketsRepliesError)
{
    const TempDir dir;
    const auto path = dir.WriteFile("data.bin", std::string(static_cast<std::size_t>(Leaf::BlockSize), 'x'));

    constexpr std::size_t WriterPackets = 3; // header and two packets of data
    const auto reply = RunBlockRead(dir.Path(), path, WriterPackets);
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

namespace {

constexpr auto ClientFile = static_cast<RemoteFileId>(FastTransport::FileSystem::ClientFileIdBit | 5U); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)

// The client opens `leaf` as `remoteFile`. Returns the server's answer.
IPacket::List RunOpen(FileTree& tree, const Leaf& leaf, int flags, RemoteFileId remoteFile)
{
    fuse_file_info fileInfo {};
    fileInfo.flags = flags;
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << InodeOf(leaf) << fileInfo << remoteFile;
    FastTransport::TaskQueue::ResponseOpenJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    return writer.GetWritedPackets();
}

// The error in the reply to a write, after its type and ID.
int RunWrite(FileTree& tree, RemoteFileId remoteFile)
{
    const std::vector<std::byte> data(10);
    MessageWriter request(MakeFreePackets(4));
    request << std::uint64_t { 1 } << remoteFile << off_t { 0 } << timespec {} << std::span<const std::byte>(data);
    FastTransport::TaskQueue::ResponseWriteJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    std::uint64_t writeId = 0;
    int error = -1;
    reader >> type >> writeId >> error;
    return error;
}

int RunFsync(FileTree& tree, RemoteFileId remoteFile)
{
    MessageWriter request(MakeFreePackets(4));
    request << std::uint64_t { 0 } << std::uint64_t { 0 } << std::uint64_t { 0 } << remoteFile << false;
    FastTransport::TaskQueue::ResponseFsyncJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    job.ReadRequest();
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    std::uint64_t ignored = 0;
    int error = -1;
    reader >> type >> ignored >> ignored >> ignored >> error;
    return error;
}

} // namespace

// The client did not wait for the open: nothing to answer, and the ID it chose
// works for what it sends next.
TEST(RemoteFileHandleRegistryTest, OpenUnderTheClientsIdIsNotAnswered)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "0123456789");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 10);
    leaf.AddRef();

    EXPECT_TRUE(RunOpen(tree, leaf, O_RDWR, ClientFile).empty());
    EXPECT_EQ(leaf.GetNlookup(), 2U);
    EXPECT_EQ(RunWrite(tree, ClientFile), 0);
    EXPECT_EQ(RunFsync(tree, ClientFile), 0);
    std::ifstream stream(path, std::ios::binary);
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(stream), {}), std::string(10, '\0'));

    const FileHandle handle;
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), ClientFile, &handle).error, 0);
    EXPECT_EQ(leaf.GetNlookup(), 1U);
}

// Regression: the release of a reader marked the path as changed by the client,
// so a change someone made on the server at that moment never reached it.
TEST(RemoteFileHandleRegistryTest, OnlyAWritersReleaseIsAnOwnChange)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "data");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4);
    leaf.AddRef();
    const FileHandle handle;

    RunOpen(tree, leaf, O_RDONLY, ClientFile);
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), ClientFile, &handle).error, 0);
    EXPECT_FALSE(tree.GetOwnChanges().IsOwnChange(path));

    RunOpen(tree, leaf, O_WRONLY, ClientFile);
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), ClientFile, &handle).error, 0);
    EXPECT_TRUE(tree.GetOwnChanges().IsOwnChange(path)) << "its close raises IN_CLOSE_WRITE";
}

// Regression: the server asked the file that was not opened, and stopped at an
// assertion.
TEST(RemoteFileHandleRegistryTest, AttributesThroughARefusedOpen)
{
    const TempDir dir;
    std::filesystem::create_directory(dir.Path() / "file");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4);
    leaf.AddRef();
    ASSERT_FALSE(RunOpen(tree, leaf, O_RDWR, ClientFile).empty()) << "a directory is not opened for writing, by root neither";

    MessageWriter message(MakeFreePackets(4));
    message << static_cast<fuse_req_t>(nullptr) << fuse_ino_t { 5 } << InodeOf(leaf) << ClientFile;
    FastTransport::TaskQueue::ResponseGetAttrJob job;
    job.InitReader(MessageReader(message.GetWritedPackets()));
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    fuse_req_t request = nullptr;
    int error = -1;
    reader >> type >> request >> error;
    EXPECT_EQ(error, 0);

    const FileHandle handle;
    RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), ClientFile, &handle);
}

// Regression: the root always belonged to root with mode 0755, so the kernel let
// nobody else create anything there.
TEST(RemoteFileHandleRegistryTest, RootHasTheAttributesOfTheDirectory)
{
    const TempDir dir;
    constexpr mode_t Mode = 01770;
    ASSERT_EQ(chmod(dir.Path().c_str(), Mode), 0);
    struct stat expected {};
    ASSERT_EQ(stat(dir.Path().c_str(), &expected), 0);
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");

    MessageWriter message(MakeFreePackets(4));
    message << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << static_cast<fuse_ino_t>(FastTransport::FileSystem::RootInode) << RemoteFileId::Invalid;
    FastTransport::TaskQueue::ResponseGetAttrJob job;
    job.InitReader(MessageReader(message.GetWritedPackets()));
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    fuse_req_t request = nullptr;
    int error = -1;
    fuse_ino_t inode = 0;
    struct stat attr {};
    reader >> type >> request >> error >> inode;
    reader >> attr.st_mode >> attr.st_nlink >> attr.st_size >> attr.st_uid >> attr.st_gid >> attr.st_mtim;
    EXPECT_EQ(error, 0);
    EXPECT_EQ(inode, static_cast<fuse_ino_t>(FUSE_ROOT_ID));
    EXPECT_EQ(attr.st_mode, static_cast<mode_t>(S_IFDIR) | Mode); // NOLINT(bugprone-signed-bitwise)
    EXPECT_EQ(attr.st_uid, expected.st_uid);
    EXPECT_EQ(attr.st_gid, expected.st_gid);
    EXPECT_EQ(attr.st_mtim.tv_sec, expected.st_mtim.tv_sec);
}

// The open failed after the application was told it succeeded: the client hears
// about it, and writes and fsync get the reason, not EBADF.
TEST(RemoteFileHandleRegistryTest, RefusedOpenGivesItsErrorToTheHandle)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto& leaf = tree.GetRoot().AddChild("missing", std::filesystem::file_type::regular, 10);
    leaf.AddRef();

    MessageReader reader(RunOpen(tree, leaf, O_RDWR, ClientFile));
    MessageType type {};
    fuse_req_t request = nullptr;
    int error = 0;
    std::uint64_t inode = 0;
    reader >> type >> request >> error >> inode;
    EXPECT_EQ(type, MessageType::ResponseOpen);
    EXPECT_EQ(request, nullptr);
    EXPECT_EQ(error, ENOENT);
    EXPECT_EQ(inode, InodeOf(leaf));

    EXPECT_EQ(RunWrite(tree, ClientFile), ENOENT);
    EXPECT_EQ(RunFsync(tree, ClientFile), ENOENT);

    const FileHandle handle;
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), ClientFile, &handle).error, 0);
    EXPECT_EQ(leaf.GetNlookup(), 1U) << "the release drops the reference of the open, failed or not";
}

// fsync also syncs the directory with the file's name, which may have changed
// since the open, or be gone.
TEST(RemoteFileHandleRegistryTest, FsyncOfARenamedOrUnlinkedFile)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "data");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4);
    leaf.AddRef();
    RunOpen(tree, leaf, O_RDWR, ClientFile);
    EXPECT_EQ(RunFsync(tree, ClientFile), 0);

    std::filesystem::create_directory(dir.Path() / "d");
    std::filesystem::rename(path, dir.Path() / "d" / "renamed");
    EXPECT_EQ(RunFsync(tree, ClientFile), 0);
    std::filesystem::remove_all(dir.Path() / "d");
    EXPECT_EQ(RunFsync(tree, ClientFile), 0);
}

namespace {

template <class Job>
IPacket::List RunJob(FileTree& tree, MessageWriter& request)
{
    Job job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    return writer.GetWritedPackets();
}

void ReclaimLeaf(FileTree& tree, std::uint64_t inode, std::uint64_t parent, std::uint64_t lookups, bool directory, const std::string& name)
{
    MessageWriter request(MakeFreePackets(4));
    request << std::uint32_t { 1 } << inode << parent << lookups << static_cast<std::uint8_t>(directory ? 1 : 0) << name;
    EXPECT_TRUE(RunJob<FastTransport::TaskQueue::ResponseReclaimLeavesJob>(tree, request).empty());
}

void ReclaimFile(FileTree& tree, RemoteFileId remoteFile, std::uint64_t inode, int flags, bool directory)
{
    MessageWriter request(MakeFreePackets(4));
    request << std::uint32_t { 1 } << remoteFile << inode << flags << static_cast<std::uint8_t>(directory ? 1 : 0);
    EXPECT_TRUE(RunJob<FastTransport::TaskQueue::ResponseReclaimFilesJob>(tree, request).empty());
}

int RunLookup(FileTree& tree, std::uint64_t parent, const std::string& name, std::uint64_t& inode)
{
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << parent << name;
    MessageReader reader(RunJob<FastTransport::TaskQueue::ResponseLookupJob>(tree, request));
    MessageType type {};
    fuse_req_t ignored = nullptr;
    std::uint64_t parentAgain = 0;
    std::string nameAgain;
    int error = -1;
    reader >> type >> ignored >> parentAgain >> nameAgain >> error;
    if (error == 0) {
        reader >> inode;
    }
    return error;
}

constexpr std::uint64_t OldDirectory = 1000; // IDs of the last run of the server
constexpr std::uint64_t OldFile = 1001;

} // namespace

// They were addresses: a new server would have followed the old one's.
TEST(RemoteFileHandleRegistryTest, InodesAreNotUsedAgain)
{
    const TempDir dir;
    (void)dir.WriteFile("file", "data");
    std::uint64_t first = 0;
    std::uint64_t second = 0;
    {
        FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
        EXPECT_EQ(RunLookup(tree, FastTransport::FileSystem::RootInode, "file", first), 0);
        EXPECT_NE(first, InodeOf(*tree.GetRoot().FindChild("file")));
        EXPECT_EQ(RunLookup(tree, FastTransport::FileSystem::RootInode, "file", second), 0);
        EXPECT_EQ(first, second) << "the same file";
        tree.GetRoot().FindChild("file")->ReleaseRef(2);
    }
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    EXPECT_EQ(RunLookup(tree, FastTransport::FileSystem::RootInode, "file", second), 0);
    EXPECT_NE(first, second);
    tree.GetRoot().FindChild("file")->ReleaseRef();
}

// The client may ask about an unlinked file it holds open, until it forgets it.
TEST(RemoteFileHandleRegistryTest, UnlinkedFileKeepsItsInode)
{
    const TempDir dir;
    (void)dir.WriteFile("file", "data");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    std::uint64_t inode = 0;
    ASSERT_EQ(RunLookup(tree, FastTransport::FileSystem::RootInode, "file", inode), 0);
    tree.GetRoot().RemoveChild("file");
    const std::weak_ptr<Leaf> leaf = tree.FindIssuedLeaf(inode);
    ASSERT_FALSE(leaf.expired());
    tree.ReleaseReferences(*leaf.lock(), 1);
    EXPECT_TRUE(leaf.expired());
    EXPECT_EQ(tree.FindIssuedLeaf(inode), nullptr);

    // Another client begins instead of the forget.
    (void)dir.WriteFile("file", "data");
    ASSERT_EQ(RunLookup(tree, FastTransport::FileSystem::RootInode, "file", inode), 0);
    tree.GetRoot().RemoveChild("file");
    const std::weak_ptr<Leaf> second = tree.FindIssuedLeaf(inode);
    ASSERT_FALSE(second.expired());
    tree.ForgetClient();
    EXPECT_TRUE(second.expired());
}

// Requests about a file nobody knows fail, each in its own way.
TEST(RemoteFileHandleRegistryTest, UnknownInodeIsAnError)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    std::uint64_t inode = 0;
    EXPECT_NE(RunLookup(tree, OldDirectory, "name", inode), 0);
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, OldFile, ClientFile, nullptr).error, EBADF);
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseDirJob>(tree, OldDirectory, ClientFile, nullptr).error, EBADF);

    ReclaimFile(tree, ClientFile, OldFile, O_RDWR, false);
    EXPECT_NE(RunWrite(tree, ClientFile), 0);
    EXPECT_NE(RunFsync(tree, ClientFile), 0);
    constexpr auto DirectoryFile = static_cast<RemoteFileId>(77); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    ReclaimFile(tree, DirectoryFile, OldDirectory, O_RDONLY, true);
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseDirJob>(tree, OldDirectory, DirectoryFile, nullptr).error, 0);
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, OldFile, ClientFile, nullptr).error, 0);
}

TEST(RemoteFileHandleRegistryTest, NewServerTakesOverFilesAndHandles)
{
    const TempDir dir;
    std::filesystem::create_directory(dir.Path() / "d");
    const auto path = dir.WriteFile("d/file", "0123456789");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    constexpr auto DirectoryFile = static_cast<RemoteFileId>(77); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)

    // NOLINTNEXTLINE(readability-suspicious-call-argument)
    ReclaimLeaf(tree, OldDirectory, FastTransport::FileSystem::RootInode, 1, true, "d");
    ReclaimLeaf(tree, OldFile, OldDirectory, 2, false, "file");
    ReclaimFile(tree, ClientFile, OldFile, O_RDWR, false);
    ReclaimFile(tree, DirectoryFile, OldDirectory, O_RDONLY, true);

    const auto leaf = tree.FindLeafByServerInode(OldFile);
    ASSERT_NE(leaf, nullptr);
    EXPECT_EQ(leaf->GetFullPath(), path);
    EXPECT_EQ(leaf->GetNlookup(), 3U) << "two lookups and the handle";
    std::uint64_t inode = 0;
    EXPECT_EQ(RunLookup(tree, OldDirectory, "file", inode), 0);
    EXPECT_EQ(inode, OldFile) << "the client's ID stays";
    EXPECT_EQ(RunWrite(tree, ClientFile), 0);
    EXPECT_EQ(RunFsync(tree, ClientFile), 0);
    EXPECT_EQ(RunFsync(tree, DirectoryFile), 0);

    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, OldFile, ClientFile, nullptr).error, 0);
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseDirJob>(tree, OldDirectory, DirectoryFile, nullptr).error, 0);
    EXPECT_EQ(leaf->GetNlookup(), 3U);

    // Another client: nothing is left of this one.
    ReclaimFile(tree, ClientFile, OldFile, O_RDWR, false);
    tree.ForgetClient();
    EXPECT_EQ(leaf->GetNlookup(), 0U);
    EXPECT_TRUE(tree.GetRoot().GetChildren().empty());
    EXPECT_EQ(tree.GetRemoteFileHandleRegistry().Acquire(ClientFile), nullptr);
}

namespace {

using Repeat = FastTransport::TaskQueue::ResponseFuseNetworkJob::Repeat;
constexpr std::uint64_t ClientInode = (1ULL << 63U) | 77U;

// The client created `name` in the root and does not wait. Returns the error
// and the inode in the answer.
std::pair<int, std::uint64_t> RunCreate(FileTree& tree, FastTransport::TaskQueue::RequestProgress& progress, Repeat repeat, const std::string& name)
{
    constexpr mode_t Mode = S_IFREG | 0640; // NOLINT(bugprone-signed-bitwise)
    fuse_file_info fileInfo {};
    fileInfo.flags = O_RDWR | O_CREAT | O_TRUNC; // NOLINT(bugprone-signed-bitwise)
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << std::uint64_t { FastTransport::FileSystem::RootInode } << name << fileInfo << Mode << getuid() << getgid() << ClientInode << ClientFile << timespec { .tv_sec = 1234, .tv_nsec = 0 };
    FastTransport::TaskQueue::ResponseCreateJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    job.SetProgress(progress, repeat);
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    fuse_req_t ignored = nullptr;
    std::uint64_t parent = 0;
    std::string answered;
    int error = -1;
    std::uint64_t inode = 0;
    reader >> type >> ignored >> parent >> answered >> error;
    if (error == 0) {
        reader >> inode;
    }
    return { error, inode };
}

std::string ContentOf(const std::filesystem::path& path)
{
    std::ifstream stream(path, std::ios::binary);
    return { std::istreambuf_iterator<char>(stream), {} };
}

} // namespace

TEST(LocalCreateTest, ServerTakesTheClientsIdsAndTime)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunCreate(tree, progress, Repeat::No, "file"), std::make_pair(0, ClientInode));
    struct stat status {};
    ASSERT_EQ(stat((dir.Path() / "file").c_str(), &status), 0);
    EXPECT_EQ(status.st_mtim.tv_sec, 1234);
    EXPECT_EQ(status.st_mode, S_IFREG | 0640U); // NOLINT(bugprone-signed-bitwise)
    EXPECT_EQ(RunWrite(tree, ClientFile), 0);
    EXPECT_EQ(ContentOf(dir.Path() / "file").size(), 10U);
}

// Someone else made the file before the client's create came: their data stays
// (the user's rule for conflicts), and both IDs mean the one file.
TEST(LocalCreateTest, ConflictKeepsWhatIsThere)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "0123456789abc");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    auto& known = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 13);
    const auto inode = tree.IssueServerInode(known);
    EXPECT_EQ(RunCreate(tree, progress, Repeat::No, "file"), std::make_pair(0, inode));
    EXPECT_EQ(tree.FindIssuedLeaf(ClientInode).get(), &known);
    EXPECT_EQ(ContentOf(path), "0123456789abc");
    EXPECT_EQ(RunWrite(tree, ClientFile), 0);
    EXPECT_EQ(ContentOf(dir.Path() / "file"), std::string(10, '\0') + "abc") << "only the client's range";
}

// It was done, only the answer was lost: whatever has the name now stays.
TEST(LocalCreateTest, WhatWasDoneIsOnlyAnswered)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunCreate(tree, progress, Repeat::Done, "gone").first, ENOENT);
    EXPECT_FALSE(std::filesystem::exists(dir.Path() / "gone"));
}

// An fsync had it done before earlier requests. The next run of the server was
// not told of the file: the client expects this create to make it known.
TEST(LocalCreateTest, WhatWasDoneEarlyIsTakenAsItIs)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "0123456789abc");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunCreate(tree, progress, Repeat::DoneEarly, "file"), std::make_pair(0, ClientInode));
    EXPECT_EQ(ContentOf(path), "0123456789abc");
    EXPECT_EQ(RunWrite(tree, ClientFile), 0);
}

TEST(LocalCreateTest, WhatWasDoneEarlyMayBeGone)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunCreate(tree, progress, Repeat::DoneEarly, "gone").first, ENOENT);
    EXPECT_FALSE(std::filesystem::exists(dir.Path() / "gone"));
}

TEST(LocalCreateTest, RefusedCreateFailsWhatFollows)
{
    const TempDir dir;
    std::filesystem::create_directory(dir.Path() / "file");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunCreate(tree, progress, Repeat::No, "file").first, EISDIR);
    EXPECT_EQ(RunWrite(tree, ClientFile), EISDIR);
}

namespace {

int RunSetXattr(FileTree& tree, FastTransport::TaskQueue::RequestProgress& progress, Repeat repeat, const std::string& name, int flags)
{
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << static_cast<fuse_ino_t>(FastTransport::FileSystem::RootInode) << name << std::uint8_t { 1 } << flags << std::string("value");
    FastTransport::TaskQueue::ResponseSetXattrJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    job.SetProgress(progress, repeat);
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    fuse_req_t ignored = nullptr;
    fuse_ino_t inode = 0;
    int error = -1;
    reader >> type >> ignored >> inode >> error;
    EXPECT_EQ(type, MessageType::ResponseSetXattr);
    return error;
}

std::pair<int, std::string> RunGetXattr(FileTree& tree, const std::string& name)
{
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FastTransport::FileSystem::RootInode) << name << std::uint64_t { 100 } << std::uint8_t { 0 };
    MessageReader reader(RunJob<FastTransport::TaskQueue::ResponseGetXattrJob>(tree, request));
    MessageType type {};
    fuse_req_t ignored = nullptr;
    int error = -1;
    std::string value;
    reader >> type >> ignored >> error;
    if (error == 0) {
        std::uint8_t sizeOnly = 1;
        reader >> sizeOnly >> value;
        EXPECT_EQ(sizeOnly, 0);
    }
    return { error, value };
}

} // namespace

// The client asks for no others, but the server must not rely on that.
TEST(ServerXattrTest, OnlyServedNames)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "security.capability", 0), EOPNOTSUPP);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "system.posix_acl_access", 0), EOPNOTSUPP);
    EXPECT_EQ(RunGetXattr(tree, "security.selinux").first, EOPNOTSUPP);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "user.a", 0), 0);
    EXPECT_EQ(RunGetXattr(tree, "user.a"), std::make_pair(0, std::string("value")));
    EXPECT_EQ(RunGetXattr(tree, ""), std::make_pair(0, std::string("user.a\0", 7)));
}

TEST(ServerXattrTest, RepeatedRequest)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "user.a", XATTR_CREATE), 0);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "user.a", XATTR_CREATE), EEXIST);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::Maybe, "user.a", XATTR_CREATE), 0);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::Done, "user.b", 0), 0);
    EXPECT_EQ(RunGetXattr(tree, "user.b").first, ENODATA) << "it is not done again";
}

#endif
