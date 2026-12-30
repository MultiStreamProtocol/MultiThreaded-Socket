#include <gtest/gtest.h>

#ifdef __linux__

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <map>
#include <string>
#include <sys/stat.h>
#include <utility>

#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestReadlinkJob.hpp"
#include "FileSystem/ResponseDirectoryJob.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "InodeOf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "ServerJobHelpers.hpp"

// The client asks for a whole directory with the first name it looks up there.

namespace FastTransport::Test {

namespace {
    using TaskQueue::RequestLookupJob;
    using TaskQueue::ResponseDirectoryJob;

    struct stat Listed(std::uint64_t inode, mode_t mode, off_t size)
    {
        auto attr = Attributes(mode, size, 5);
        attr.st_ino = inode;
        return attr;
    }

    // What the server sends of a directory: the names with the targets of links.
    struct Sent {
        std::map<std::string, std::string> names;
        bool complete = false;
        // Of the directory itself.
        bool hasStatus = false;
    } __attribute__((aligned(64)));
    Sent AskServer(FileSystem::FileTree& tree, std::uint64_t inode, bool ahead)
    {
        Protocol::MessageWriter request(MakeFreePackets(4));
        request << std::uint64_t { 1 } << inode << ahead;
        Protocol::MessageReader reply(RunJob<ResponseDirectoryJob>(tree, request, 400));
        MessageType type {};
        std::uint64_t requestId = 0;
        std::uint64_t directory = 0;
        bool more = false;
        Sent sent;
        reply >> type >> requestId >> directory >> sent.hasStatus;
        EXPECT_EQ(type, MessageType::ResponseDirectory);
        EXPECT_EQ(directory, inode);
        const auto readStatus = [&reply](std::string& linkTarget) {
            int error = 0;
            struct stat attr {};
            bool noXattrs = false;
            reply >> error >> attr.st_ino >> attr.st_mode >> attr.st_nlink >> attr.st_size >> attr.st_uid >> attr.st_gid >> attr.st_mtim >> attr.st_atim >> attr.st_ctim >> attr.st_rdev;
            reply >> noXattrs >> linkTarget;
        };
        if (sent.hasStatus) {
            std::string linkTarget;
            readStatus(linkTarget);
        }
        reply >> more;
        while (more && !reply.IsBad()) {
            std::string name;
            reply >> name;
            readStatus(sent.names[name]);
            reply >> more;
        }
        reply >> sent.complete;
        EXPECT_FALSE(reply.IsBad());
        return sent;
    }

    void CreateFiles(const std::filesystem::path& directory, std::size_t count)
    {
        std::filesystem::create_directories(directory);
        for (std::size_t index = 0; index < count; ++index) {
            std::ofstream(directory / std::to_string(index)) << "data";
        }
    }
} // namespace

// Regression: with a round trip of 100 ms, 50 files in a directory the client did not know
// took 5 s to create: each name was asked for.
TEST_F(MetadataCacheTest, OneLookupBringsTheDirectory)
{
    ReceiveSession(Caller, DirectoryMode);
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "first")));
    ASSERT_NE(next, nullptr);
    const auto lookup = lastRequest;
    const auto whole = std::move(next);
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "second")));
    EXPECT_EQ(next, nullptr) << "it is asked for once";

    ASSERT_TRUE(SendAs(lookup + 100, *whole));
    ReceiveDirectory({ { "file", Listed(20, FileMode, 100) }, { "link", Listed(21, S_IFLNK | 0777, 6) }, { "dir", Listed(22, DirectoryMode, 0) } }, true); // NOLINT(bugprone-signed-bitwise)

    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "new"));
    EXPECT_FALSE(CreateFile(FUSE_ROOT_ID, "new").Empty()) << "without waiting";
    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "file")));
    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "link")));
    const auto& link = *tree.GetRoot().FindChild("link");
    EXPECT_FALSE(Send(TaskQueue::RequestReadlinkJob(session.NewRequest(), InodeOf(link))));
    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "dir"))) << "for a second";
    tree.GetRoot().FindChild("dir")->Client().InvalidateAttributes();
    EXPECT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "dir"))) << "nobody watches it";
}

// The application goes on while the answer is on its way.
TEST_F(MetadataCacheTest, OwnChangesOutliveTheDirectorySentInAdvance)
{
    ReceiveSession(Caller, DirectoryMode);
    const auto& removed = AddKnown("removed", std::filesystem::file_type::regular, Listed(0, FileMode, 1));
    const auto removedInode = removed.GetServerInode();
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "made")));
    ReceiveMissing(lastRequest, "made");
    const auto whole = std::move(next);
    ASSERT_NE(whole, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 100, *whole));
    const auto asked = lastRequest;
    const auto made = CreateFile(FUSE_ROOT_ID, "made");
    ASSERT_FALSE(made.Empty());
    const auto gone = Remove(FUSE_ROOT_ID, "removed", false);
    ASSERT_FALSE(gone.Empty());
    (void)tree.TakeServerForgets(10);

    lastRequest = asked;
    ReceiveDirectory({ { "removed", Listed(removedInode, FileMode, 1) }, { "other", Listed(20, FileMode, 100) } }, true);

    EXPECT_EQ(tree.GetRoot().FindChild("made").get(), made.leaf.get());
    EXPECT_EQ(tree.GetRoot().FindChild("removed"), nullptr);
    EXPECT_NE(tree.GetRoot().FindChild("other"), nullptr);
    EXPECT_EQ(tree.TakeServerForgets(10).size(), 1U) << "the server counted a lookup of the removed one";
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "removed"));
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "none"));
}

TEST_F(MetadataCacheTest, OutdatedOrIncompleteDirectoryIsNotTrusted)
{
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "name")));
    auto whole = std::move(next);
    ASSERT_TRUE(SendAs(lastRequest + 100, *whole));
    ReceiveDirectory({}, false);
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "other"));

    // The notifications of the server were lost meanwhile.
    tree.SetMetadataLifetime(std::chrono::minutes(1));
    tree.GetClientSession().InvalidateMetadata();
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "name")));
    whole = std::move(next);
    ASSERT_NE(whole, nullptr) << "what was asked before does not count";
    ASSERT_TRUE(SendAs(lastRequest + 100, *whole));
    const auto asked = lastRequest;
    tree.GetClientSession().InvalidateMetadata();
    lastRequest = asked;
    ReceiveDirectory({ { "file", Listed(20, FileMode, 100) } }, true);
    EXPECT_EQ(tree.GetRoot().FindChild("file"), nullptr);
    EXPECT_EQ(tree.TakeServerForgets(10).size(), 1U);
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "other"));
}

// The kernel does not hold it, so it goes when it has not been used for the lifetime.
TEST_F(MetadataCacheTest, UnusedEntriesSentInAdvanceAreForgotten)
{
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "name")));
    const auto whole = std::move(next);
    ASSERT_TRUE(SendAs(lastRequest + 100, *whole));
    ReceiveDirectory({ { "file", Listed(20, FileMode, 100) } }, true);
    ASSERT_NE(tree.GetRoot().FindChild("file"), nullptr);
    EXPECT_TRUE(tree.DropUnusedLeaves(std::chrono::steady_clock::now() + tree.GetMetadataLifetime() + std::chrono::seconds(1)).empty());
    EXPECT_EQ(tree.GetRoot().FindChild("file"), nullptr);
    const auto forgets = tree.TakeServerForgets(10);
    ASSERT_EQ(forgets.size(), 1U);
    EXPECT_EQ(forgets.front().serverInode, 20U);
    EXPECT_EQ(forgets.front().nlookup, 1U);
}

TEST(DirectoryInAdvanceTest, ServerSendsAllOrNothing)
{
    const TempDir dir;
    const auto share = dir.Path() / "share";
    CreateFiles(share, 3);
    std::filesystem::create_symlink("nowhere", share / "link");
    std::filesystem::create_directory(share / "dir");
    FileSystem::FileTree tree(std::filesystem::path(share), dir.Path() / "cache");

    auto sent = AskServer(tree, FileSystem::RootInode, false);
    EXPECT_TRUE(sent.complete);
    EXPECT_EQ(sent.names, (std::map<std::string, std::string> { { "0", "" }, { "1", "" }, { "2", "" }, { "dir", "" }, { "link", "nowhere" } }));

    CreateFiles(share, ResponseDirectoryJob::MaxEntries);
    sent = AskServer(tree, FileSystem::RootInode, false);
    EXPECT_FALSE(sent.complete) << "too many";
    EXPECT_TRUE(sent.names.empty());

    sent = AskServer(tree, 12345, false);
    EXPECT_FALSE(sent.complete) << "there is none";
    tree.GetServerFiles().ForgetClient();
}

// What is mounted there may be the client of this server: both would wait for each other.
TEST(DirectoryInAdvanceTest, MountPointsAreNotReadAhead)
{
    const TempDir dir;
    FileSystem::FileTree tree(std::filesystem::path("/"), dir.Path() / "cache");
    const auto inode = tree.GetServerFiles().IssueServerInode(tree.GetRoot().AddChild("proc", std::filesystem::file_type::directory, 0));
    const auto sent = AskServer(tree, inode, true);
    EXPECT_FALSE(sent.complete);
    EXPECT_FALSE(sent.hasStatus);
    EXPECT_TRUE(sent.names.empty());
}

} // namespace FastTransport::Test

#endif // __linux__
