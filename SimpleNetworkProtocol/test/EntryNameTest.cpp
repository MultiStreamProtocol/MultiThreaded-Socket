#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <map>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <vector>

#include "FileHelpers.hpp"
#include "FileKind.hpp"
#include "FileSystem/EntryName.hpp"
#include "FileSystem/ResponseCreateJob.hpp"
#include "FileSystem/ResponseLinkJob.hpp"
#include "FileSystem/ResponseLookupJob.hpp"
#include "FileSystem/ResponseMknodJob.hpp"
#include "FileSystem/ResponseReclaimLeavesJob.hpp"
#include "FileSystem/ResponseRenameJob.hpp"
#include "FileSystem/ResponseUnlinkJob.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestProgress.hpp"
#include "ServerJobHelpers.hpp"

// Names from a client that is not honest: none may lead out of the directory it
// is for.

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::FileSystem::RootInode;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::CheckEntryName;
using FastTransport::TaskQueue::FileKind;
using FastTransport::TaskQueue::RequestProgress;
using FastTransport::TaskQueue::ResponseCreateJob;
using FastTransport::TaskQueue::ResponseLinkJob;
using FastTransport::TaskQueue::ResponseLookupJob;
using FastTransport::TaskQueue::ResponseMknodJob;
using FastTransport::TaskQueue::ResponseReclaimLeavesJob;
using FastTransport::TaskQueue::ResponseReclaimRenameJob;
using FastTransport::TaskQueue::ResponseRenameJob;
using FastTransport::TaskQueue::ResponseUnlinkJob;
using FastTransport::Test::ClientFile;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MakeFreePackets;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::Repeat;
using FastTransport::Test::RunJob;
using FastTransport::Test::RunWrite;
using FastTransport::Test::TempDir;

constexpr std::uint64_t Waiting = 7; // the ID of a request somebody waits for
constexpr std::uint64_t NotWaiting = 0;
constexpr std::uint64_t ClientInode = (1ULL << 63U) | 77U;
constexpr std::uint64_t OldFile = 1000; // IDs of the last run of the server

// By path: the content of a file, the target of a link.
using Files = std::map<std::string, std::string>;

class EntryNameTest : public testing::Test {
protected:
    void SetUp() override
    {
        std::filesystem::create_directories(root / "a");
        (void)dir.WriteFile("outside", "secret");
        (void)dir.WriteFile("export/file", "data");
        (void)dir.WriteFile("export/a/b", "deeper");
        std::filesystem::create_hard_link(root / "file", dir.Path() / "link");
        before = ReadFiles();
    }

    [[nodiscard]] std::vector<std::string> BadNames() const
    {
        return {
            "",
            ".",
            "..",
            "../outside",
            "../new",
            "a/b",
            "a/new",
            (dir.Path() / "outside").native(),
            (dir.Path() / "new").native(),
            std::string { 'f', 'i', 'l', 'e', '\0', 'x' },
        };
    }

    // The export and what is around it, but not what is in the server's cache.
    [[nodiscard]] Files ReadFiles() const
    {
        Files files;
        for (auto entry = std::filesystem::recursive_directory_iterator(dir.Path()); entry != std::filesystem::recursive_directory_iterator(); ++entry) {
            const auto& path = entry->path();
            if (path.filename() == "cache") {
                entry.disable_recursion_pending();
            }
            const auto type = entry->symlink_status().type();
            std::string content = "directory";
            if (type == std::filesystem::file_type::regular) {
                content = "file " + ReadWhole(path);
            } else if (type == std::filesystem::file_type::symlink) {
                content = "link " + std::filesystem::read_symlink(path).native();
            }
            files[path.native()] = content;
        }
        return files;
    }

    template <class Job>
    MessageReader Run(MessageWriter& request, Repeat repeat)
    {
        Job job;
        job.InitReader(MessageReader(request.GetWritedPackets()));
        job.SetProgress(progress, repeat);
        MessageWriter writer(MakeFreePackets(4));
        job.ExecuteResponse({}, writer, tree);
        return MessageReader(writer.GetWritedPackets());
    }

    // The answers but that of a rename begin alike.
    template <class Job>
    int RunForError(MessageWriter& request, Repeat repeat)
    {
        MessageReader reader = Run<Job>(request, repeat);
        MessageType type {};
        std::uint64_t requestId = 0;
        std::uint64_t parent = 0;
        std::string name;
        int error = -1;
        reader >> type >> requestId >> parent >> name >> error;
        return error;
    }

    int Lookup(const std::string& name)
    {
        MessageWriter request(MakeFreePackets(4));
        request << Waiting << RootInode << name;
        return RunForError<ResponseLookupJob>(request, Repeat::No);
    }

    int Create(std::uint64_t requestId, const std::string& name, Repeat repeat)
    {
        constexpr std::int32_t Flags = O_RDWR | O_CREAT | O_TRUNC; // NOLINT(bugprone-signed-bitwise)
        constexpr mode_t Mode = S_IFREG | 0640; // NOLINT(bugprone-signed-bitwise)
        const bool waits = requestId != NotWaiting;
        const std::uint64_t inode = waits ? 0 : ClientInode;
        const RemoteFileId file = waits ? RemoteFileId::Invalid : ClientFile;
        MessageWriter request(MakeFreePackets(4));
        request << requestId << RootInode << name << Flags << Mode << getuid() << getgid() << inode << file << timespec {};
        return RunForError<ResponseCreateJob>(request, repeat);
    }

    int Mknod(const std::string& name, mode_t mode)
    {
        MessageWriter request(MakeFreePackets(4));
        request << Waiting << RootInode << name << mode << dev_t {} << getuid() << getgid() << std::uint64_t { 0 } << timespec {} << std::string("target");
        return RunForError<ResponseMknodJob>(request, Repeat::No);
    }

    int Unlink(const std::string& name, bool directory)
    {
        MessageWriter request(MakeFreePackets(4));
        request << Waiting << RootInode << name << static_cast<std::uint8_t>(directory ? 1 : 0);
        MessageReader reader = Run<ResponseUnlinkJob>(request, Repeat::No);
        MessageType type {};
        std::uint64_t requestId = 0;
        std::string nameAgain;
        int error = -1;
        reader >> type >> requestId >> nameAgain >> error;
        return error;
    }

    int Rename(const std::string& name, const std::string& newName)
    {
        MessageWriter request(MakeFreePackets(4));
        request << Waiting << RootInode << name << RootInode << newName << std::uint32_t { 0 };
        MessageReader reader = Run<ResponseRenameJob>(request, Repeat::No);
        MessageType type {};
        std::uint64_t ignored = 0;
        std::string nameAgain;
        std::uint32_t flags = 0;
        int error = -1;
        reader >> type >> ignored >> nameAgain >> nameAgain >> flags >> error;
        return error;
    }

    int Link(std::uint64_t requestId, std::uint64_t inode, const std::string& name)
    {
        MessageWriter request(MakeFreePackets(4));
        request << requestId << inode << RootInode << name;
        return RunForError<ResponseLinkJob>(request, Repeat::No);
    }

    static void WriteReclaimed(MessageWriter& request, std::uint64_t inode, const std::string& name)
    {
        request << inode << RootInode << std::uint64_t { 1 } << FileKind::Regular << name;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    TempDir dir;
    std::filesystem::path root = dir.Path() / "export";
    FileTree tree { std::filesystem::path(root), dir.Path() / "cache" };
    RequestProgress progress { dir.Path() / "cache" / "progress" };
    Files before;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

TEST_F(EntryNameTest, Check)
{
    for (const auto& name : BadNames()) {
        EXPECT_EQ(CheckEntryName(name), EINVAL) << name;
    }
    for (const std::string_view name : { "file", "...", "..x", ".hidden", "with space" }) {
        EXPECT_EQ(CheckEntryName(name), 0) << name;
    }
    EXPECT_EQ(CheckEntryName(std::string(255, 'x')), 0);
    EXPECT_EQ(CheckEntryName(std::string(256, 'x')), ENAMETOOLONG);
}

TEST_F(EntryNameTest, Lookup)
{
    for (const auto& name : BadNames()) {
        EXPECT_EQ(Lookup(name), EINVAL) << name;
    }
    EXPECT_TRUE(tree.GetRoot().GetChildren().empty());
}

TEST_F(EntryNameTest, Create)
{
    for (const auto& name : BadNames()) {
        EXPECT_EQ(Create(Waiting, name, Repeat::No), EINVAL) << name;
        EXPECT_EQ(ReadFiles(), before) << name;
    }
}

// The application was told that the file is there: what it does next fails with
// the reason.
TEST_F(EntryNameTest, CreateWithoutWaiting)
{
    for (const auto& name : BadNames()) {
        EXPECT_EQ(Create(NotWaiting, name, Repeat::No), EINVAL) << name;
        EXPECT_EQ(RunWrite(tree, ClientFile), EINVAL) << name;
        EXPECT_NE(tree.GetServerFiles().GetRemoteFileHandleRegistry().Take(ClientFile), nullptr) << name;
        EXPECT_EQ(ReadFiles(), before) << name;
    }
}

// The client says that it sends the request again, and a create that was done
// makes the file if it is not there.
TEST_F(EntryNameTest, RepeatedCreate)
{
    EXPECT_EQ(Create(Waiting, "../new", Repeat::Done), EINVAL);
    EXPECT_EQ(ReadFiles(), before);
}

TEST_F(EntryNameTest, Mknod)
{
    constexpr std::array<mode_t, 3> Modes { S_IFDIR | 0755, S_IFREG | 0644, S_IFLNK | 0777 }; // NOLINT(bugprone-signed-bitwise)
    for (const auto& name : BadNames()) {
        for (const mode_t mode : Modes) {
            EXPECT_EQ(Mknod(name, mode), EINVAL) << name << " mode: " << mode;
            EXPECT_EQ(ReadFiles(), before) << name << " mode: " << mode;
        }
    }
}

TEST_F(EntryNameTest, Unlink)
{
    // rmdir removes only an empty directory.
    std::filesystem::create_directory(dir.Path() / "empty");
    before = ReadFiles();
    auto names = BadNames();
    names.emplace_back("../empty");
    for (const auto& name : names) {
        for (const bool directory : { false, true }) {
            EXPECT_EQ(Unlink(name, directory), EINVAL) << name << " directory: " << directory;
            EXPECT_EQ(ReadFiles(), before) << name << " directory: " << directory;
        }
    }
}

TEST_F(EntryNameTest, Rename)
{
    for (const auto& name : BadNames()) {
        EXPECT_EQ(Rename(name, "moved"), EINVAL) << name;
        EXPECT_EQ(ReadFiles(), before) << "from " << name;
        EXPECT_EQ(Rename("file", name), EINVAL) << name;
        EXPECT_EQ(ReadFiles(), before) << "to " << name;
    }
}

TEST_F(EntryNameTest, Link)
{
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4);
    std::uint64_t lookups = 0;
    for (const auto& name : BadNames()) {
        EXPECT_EQ(Link(Waiting, InodeOf(leaf), name), EINVAL) << name;
        EXPECT_EQ(leaf.GetNlookup(), lookups) << name;
        EXPECT_EQ(Link(NotWaiting, InodeOf(leaf), name), EINVAL) << name;
        ++lookups;
        EXPECT_EQ(leaf.GetNlookup(), lookups) << "the client counts one: " << name;
        EXPECT_EQ(ReadFiles(), before) << name;
    }
    leaf.ReleaseRef(leaf.GetNlookup());
}

// Every later request would use the name. What else is in the message is taken.
TEST_F(EntryNameTest, ReclaimedLeaves)
{
    const auto names = BadNames();
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<std::uint32_t>(names.size() + 1);
    std::uint64_t inode = OldFile;
    for (const auto& name : names) {
        WriteReclaimed(request, ++inode, name);
    }
    WriteReclaimed(request, OldFile, "file");
    EXPECT_TRUE(RunJob<ResponseReclaimLeavesJob>(tree, request).empty());

    for (; inode != OldFile; --inode) {
        EXPECT_EQ(tree.FindLeafByServerInode(inode), nullptr) << names[inode - OldFile - 1];
    }
    EXPECT_EQ(tree.GetRoot().GetChildren().size(), 1U);
    const auto leaf = tree.FindLeafByServerInode(OldFile);
    ASSERT_NE(leaf, nullptr);
    EXPECT_EQ(leaf->GetFullPath(), root / "file");
    leaf->ReleaseRef();
}

TEST_F(EntryNameTest, ReclaimedSecondName)
{
    MessageWriter request(MakeFreePackets(4));
    request << std::uint32_t { 2 };
    WriteReclaimed(request, OldFile, "file");
    WriteReclaimed(request, OldFile, "../link");
    EXPECT_TRUE(RunJob<ResponseReclaimLeavesJob>(tree, request).empty());

    const auto leaf = tree.FindLeafByServerInode(OldFile);
    ASSERT_NE(leaf, nullptr);
    EXPECT_EQ(leaf->GetNames().size(), 1U);
    leaf->ReleaseRef();
}

TEST_F(EntryNameTest, ReclaimedRename)
{
    // Not on the disk, as if it had been renamed.
    const auto& leaf = tree.GetRoot().AddChild("renamed", std::filesystem::file_type::regular, 0);
    MessageWriter request(MakeFreePackets(4));
    request << Waiting << RootInode << std::string("renamed") << RootInode << std::string("../outside") << std::uint32_t { 0 };
    EXPECT_TRUE(RunJob<ResponseReclaimRenameJob>(tree, request).empty());

    EXPECT_EQ(tree.GetRoot().FindChild("renamed").get(), &leaf);
    EXPECT_EQ(leaf.GetFullPath(), root / "renamed");
}

#endif // __linux__
