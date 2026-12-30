#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

#include "FileHandle.hpp"
#include "FileSystem/ResponseDiskJob.hpp"
#include "FileSystem/ResponseGetAttrJob.hpp"
#include "FileSystem/ResponseLookupJob.hpp"
#include "FileSystem/ResponseReclaimLeavesJob.hpp"
#include "FileSystem/ResponseReleaseDirJob.hpp"
#include "FileSystem/ResponseReleaseJob.hpp"
#include "FileSystem/ResponseSetAttrJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "Inode.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"
#include "ServerJobHelpers.hpp"

using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::NativeFile;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Test::ClientFile;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MakeFreePackets;
using FastTransport::Test::RunFsync;
using FastTransport::Test::RunJob;
using FastTransport::Test::RunOpen;
using FastTransport::Test::RunRelease;
using FastTransport::Test::RunWrite;
using FastTransport::Test::RunWriteAt;
using FastTransport::Test::RunWriteByUser;
using FastTransport::Test::TempDir;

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

// The kernel of the client leaves it to the server if the write is direct.
TEST(RemoteFileHandleRegistryTest, WriteByAUserDropsTheSetUserIdBits)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "0123456789");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 10);
    leaf.AddRef();
    ASSERT_TRUE(RunOpen(tree, leaf, O_WRONLY, ClientFile).empty());

    const auto modeAfter = [&](mode_t mode, bool byUser) {
        EXPECT_EQ(chmod(path.c_str(), mode), 0);
        EXPECT_EQ(byUser ? RunWriteByUser(tree, ClientFile) : RunWrite(tree, ClientFile), 0);
        struct stat status {};
        EXPECT_EQ(stat(path.c_str(), &status), 0);
        return status.st_mode & 07777U;
    };
    EXPECT_EQ(modeAfter(06755, true), 0755U);
    EXPECT_EQ(modeAfter(06745, true), 02745U) << "not executable by the group: no set-group-ID program";
    EXPECT_EQ(modeAfter(01644, true), 01644U);
    if (geteuid() == 0) {
        EXPECT_EQ(modeAfter(06755, false), 06755U);
    }
}

// The part goes to the disk after the answer, maybe when the client has closed the file.
TEST(RemoteFileHandleRegistryTest, WriteThatCompletesAPartLeavesItToBeWritten)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 0);
    leaf.AddRef();
    ASSERT_TRUE(RunOpen(tree, leaf, O_WRONLY, ClientFile).empty());

    FastTransport::TaskQueue::ResponseDiskJob::FollowUp followUp;
    EXPECT_EQ(RunWriteAt(tree, ClientFile, 0, followUp), 0);
    EXPECT_FALSE(followUp);
    EXPECT_EQ(RunWriteAt(tree, ClientFile, NativeFile::WritebackStep - 5, followUp), 0);
    ASSERT_TRUE(followUp);

    const FileHandle handle;
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), ClientFile, &handle).error, 0);
    followUp();
    EXPECT_EQ(std::filesystem::file_size(path), static_cast<std::uintmax_t>(NativeFile::WritebackStep) + 5);
}

// The client waits: the answer is the ID of the file and nothing else.
TEST(RemoteFileHandleRegistryTest, OpenIsAnsweredWithTheIdOfTheFile)
{
    const TempDir dir;
    (void)dir.WriteFile("file", "data");
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4);
    leaf.AddRef();

    MessageReader reader(RunOpen(tree, leaf, O_RDWR, RemoteFileId::Invalid));
    MessageType type {};
    std::uint64_t request = 1;
    int error = -1;
    auto remoteFile = RemoteFileId::Invalid;
    reader >> type >> request >> error >> remoteFile;
    EXPECT_EQ(type, MessageType::ResponseOpen);
    EXPECT_EQ(request, 0U);
    EXPECT_EQ(error, 0);
    EXPECT_NE(tree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(remoteFile), nullptr);
    EXPECT_EQ(RunWrite(tree, remoteFile), 0) << "opened with the flags of the request";

    const FileHandle handle;
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), remoteFile, &handle).error, 0);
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
    EXPECT_FALSE(tree.GetServerFiles().GetOwnChanges().IsOwnChange(path));

    RunOpen(tree, leaf, O_WRONLY, ClientFile);
    EXPECT_EQ(RunRelease<FastTransport::TaskQueue::ResponseReleaseJob>(tree, InodeOf(leaf), ClientFile, &handle).error, 0);
    EXPECT_TRUE(tree.GetServerFiles().GetOwnChanges().IsOwnChange(path)) << "its close raises IN_CLOSE_WRITE";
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
    std::uint64_t links = 0;
    reader >> type >> request >> error >> inode;
    reader >> attr.st_mode >> links >> attr.st_size >> attr.st_uid >> attr.st_gid >> attr.st_mtim;
    EXPECT_EQ(error, 0);
    EXPECT_EQ(inode, static_cast<fuse_ino_t>(FUSE_ROOT_ID));
    EXPECT_EQ(attr.st_mode, static_cast<mode_t>(S_IFDIR) | Mode); // NOLINT(bugprone-signed-bitwise)
    EXPECT_EQ(attr.st_uid, expected.st_uid);
    EXPECT_EQ(attr.st_gid, expected.st_gid);
    EXPECT_EQ(attr.st_mtim.tv_sec, expected.st_mtim.tv_sec);
}

// Regression: the number of links was sent as nlink_t, which has 8 bytes on x86-64
// and 4 on arm64, so between the two all that follows it was read wrong. Without the
// fix this fails on arm64 only.
TEST(RemoteFileHandleRegistryTest, AttributesHaveTheSameLayoutOnEachArchitecture)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "12345");
    std::filesystem::create_hard_link(path, dir.Path() / "other");
    struct stat expected {};
    ASSERT_EQ(stat(path.c_str(), &expected), 0);
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");

    const auto expectAttributes = [&expected](MessageReader& reader) {
        std::uint64_t inode = 0;
        std::uint32_t mode = 0;
        std::uint64_t links = 0;
        std::uint64_t size = 0;
        std::uint32_t user = 0;
        std::uint32_t group = 0;
        std::int64_t seconds = 0;
        std::int64_t nanoseconds = 0;
        reader >> inode >> mode >> links >> size >> user >> group >> seconds >> nanoseconds;
        EXPECT_FALSE(reader.IsBad());
        EXPECT_EQ(mode, expected.st_mode);
        EXPECT_EQ(links, 2U);
        EXPECT_EQ(size, 5U);
        EXPECT_EQ(user, expected.st_uid);
        EXPECT_EQ(group, expected.st_gid);
        EXPECT_EQ(seconds, expected.st_mtim.tv_sec);
        EXPECT_EQ(nanoseconds, expected.st_mtim.tv_nsec);
        return inode;
    };
    constexpr std::uint64_t ClientInode = 2;
    MessageType type {};
    std::uint64_t requestId = 0;
    std::uint64_t parent = 0;
    std::string name;
    int error = -1;
    std::uint64_t file = 0;
    {
        SCOPED_TRACE("lookup");
        MessageWriter message(MakeFreePackets(4));
        message << std::uint64_t { 1 } << static_cast<std::uint64_t>(FastTransport::FileSystem::RootInode) << std::string("file");
        MessageReader reader(RunJob<FastTransport::TaskQueue::ResponseLookupJob>(tree, message));
        reader >> type >> requestId >> parent >> name >> error;
        ASSERT_EQ(error, 0);
        file = expectAttributes(reader);
    }
    {
        SCOPED_TRACE("getattr");
        MessageWriter message(MakeFreePackets(4));
        message << std::uint64_t { 1 } << ClientInode << file << RemoteFileId::Invalid;
        MessageReader reader(RunJob<FastTransport::TaskQueue::ResponseGetAttrJob>(tree, message));
        reader >> type >> requestId >> error;
        ASSERT_EQ(error, 0);
        EXPECT_EQ(expectAttributes(reader), ClientInode);
    }
    {
        SCOPED_TRACE("setattr");
        MessageWriter message(MakeFreePackets(4));
        message << std::uint64_t { 1 } << ClientInode << file << RemoteFileId::Invalid
                << 0 << mode_t {} << uid_t {} << gid_t {} << off_t {} << timespec {} << timespec {}; // changes nothing
        MessageReader reader(RunJob<FastTransport::TaskQueue::ResponseSetAttrJob>(tree, message));
        reader >> type >> requestId >> error;
        ASSERT_EQ(error, 0);
        EXPECT_EQ(expectAttributes(reader), ClientInode);
    }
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
    const std::weak_ptr<Leaf> leaf = tree.GetServerFiles().FindIssuedLeaf(inode);
    ASSERT_FALSE(leaf.expired());
    tree.GetServerFiles().ReleaseReferences(*leaf.lock(), 1);
    EXPECT_TRUE(leaf.expired());
    EXPECT_EQ(tree.GetServerFiles().FindIssuedLeaf(inode), nullptr);

    // Another client begins instead of the forget.
    (void)dir.WriteFile("file", "data");
    ASSERT_EQ(RunLookup(tree, FastTransport::FileSystem::RootInode, "file", inode), 0);
    tree.GetRoot().RemoveChild("file");
    const std::weak_ptr<Leaf> second = tree.GetServerFiles().FindIssuedLeaf(inode);
    ASSERT_FALSE(second.expired());
    tree.GetServerFiles().ForgetClient();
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
    tree.GetServerFiles().ForgetClient();
    EXPECT_EQ(leaf->GetNlookup(), 0U);
    EXPECT_TRUE(tree.GetRoot().GetChildren().empty());
    EXPECT_EQ(tree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(ClientFile), nullptr);
}

#endif // __linux__
