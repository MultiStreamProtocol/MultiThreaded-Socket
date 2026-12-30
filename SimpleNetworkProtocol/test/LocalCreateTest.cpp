#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

#include "FileSystem/ResponseCreateJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "Inode.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestProgress.hpp"
#include "ServerJobHelpers.hpp"

using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Test::ClientFile;
using FastTransport::Test::MakeFreePackets;
using FastTransport::Test::Repeat;
using FastTransport::Test::RunWrite;
using FastTransport::Test::TempDir;

namespace {

constexpr std::uint64_t ClientInode = (1ULL << 63U) | 77U;

// The client created `name` in the root and does not wait. Returns the error
// and the inode in the answer.
std::pair<int, std::uint64_t> RunCreate(FileTree& tree, FastTransport::TaskQueue::RequestProgress& progress, Repeat repeat, const std::string& name)
{
    constexpr mode_t Mode = S_IFREG | 0640; // NOLINT(bugprone-signed-bitwise)
    constexpr std::int32_t Flags = O_RDWR | O_CREAT | O_TRUNC; // NOLINT(bugprone-signed-bitwise)
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << std::uint64_t { FastTransport::FileSystem::RootInode } << name << Flags << Mode << getuid() << getgid() << ClientInode << ClientFile << timespec { .tv_sec = 1234, .tv_nsec = 0 };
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
        struct stat attr {};
        std::uint64_t links = 0;
        auto remoteFile = FastTransport::FileSystem::RemoteFileId::Invalid;
        reader >> inode >> attr.st_mode >> links >> attr.st_size >> attr.st_uid >> attr.st_gid >> attr.st_mtim >> attr.st_atim >> attr.st_ctim >> attr.st_rdev;
        reader >> remoteFile;
        EXPECT_EQ(remoteFile, ClientFile);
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
    const auto inode = tree.GetServerFiles().IssueServerInode(known);
    EXPECT_EQ(RunCreate(tree, progress, Repeat::No, "file"), std::make_pair(0, inode));
    EXPECT_EQ(tree.GetServerFiles().FindIssuedLeaf(ClientInode).get(), &known);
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

// The same while the server still knows the file.
TEST(LocalCreateTest, WhatIsKnownIsAnsweredAgain)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunCreate(tree, progress, Repeat::No, "file"), std::make_pair(0, ClientInode));
    EXPECT_EQ(RunCreate(tree, progress, Repeat::Done, "file"), std::make_pair(0, ClientInode));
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

#endif // __linux__
