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
        bool all = false;
        bool more = false;
        std::string next;
        std::string after;
        // Of the directory itself.
        bool hasStatus = false;
    } __attribute__((aligned(128)));
    Sent AskServer(FileSystem::FileTree& tree, std::uint64_t inode, bool ahead, bool inParts, const std::string& after, bool goesOn)
    {
        Protocol::MessageWriter request(MakeFreePackets(4));
        request << std::uint64_t { 1 } << inode << ahead << inParts << goesOn << after;
        Protocol::MessageReader reply(RunJob<ResponseDirectoryJob>(tree, request, 400));
        MessageType type {};
        std::uint64_t requestId = 0;
        std::uint64_t directory = 0;
        std::string sentAfter;
        bool more = false;
        Sent sent;
        reply >> type >> requestId >> directory >> sentAfter >> sent.hasStatus;
        if (goesOn) {
            sent.after = sentAfter;
        } else {
            EXPECT_EQ(sentAfter, after);
        }
        EXPECT_EQ(type, MessageType::ResponseDirectory);
        EXPECT_EQ(directory, inode);
        const auto readStatus = [&reply](std::string& linkTarget) {
            int error = 0;
            struct stat attr {};
            std::uint64_t links = 0;
            bool noXattrs = false;
            reply >> error >> attr.st_ino >> attr.st_mode >> links >> attr.st_size >> attr.st_uid >> attr.st_gid >> attr.st_mtim >> attr.st_atim >> attr.st_ctim >> attr.st_rdev;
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
        reply >> sent.all >> sent.more >> sent.next;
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

// Regression: the client knew no names of a directory with more than 1000 entries, so each
// lookup in it took a round trip.
TEST_F(MetadataCacheTest, LookupsBringTheNextParts)
{
    ReceiveSession(Caller, DirectoryMode);
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "x")));
    auto part = std::move(next);
    ASSERT_NE(part, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 100, *part));
    ReceivePart({ { "a", Listed(20, FileMode, 1) }, { "b", Listed(21, FileMode, 1) } }, { .after = "", .next = "b", .more = true, .all = true });
    EXPECT_TRUE(scheduler.TakeRequests().empty()) << "nobody has asked for another name";
    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "a")));
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "a1")) << "not known before the last part";

    part = std::move(next);
    ASSERT_NE(part, nullptr) << "for a1";
    ASSERT_TRUE(SendAs(lastRequest + 100, *part));
    const auto asked = lastRequest;
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "z")));
    EXPECT_EQ(next, nullptr) << "one is on its way";
    lastRequest = asked;
    ReceivePart({ { "c", Listed(22, FileMode, 1) } }, { .after = "b", .next = "c", .more = true, .all = true });
    const auto requests = scheduler.TakeRequests();
    ASSERT_EQ(requests.size(), 1U) << "z was not in it";
    ASSERT_TRUE(SendAs(lastRequest + 100, *requests.front()));
    ReceivePart({ { "d", Listed(23, FileMode, 1) } }, { .after = "c", .next = "c", .more = false, .all = true });
    EXPECT_TRUE(tree.GetRoot().Directory().ChildrenKnown());
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "none"));
    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "d")));
}

TEST_F(MetadataCacheTest, PartsWithAGapDoNotMakeTheNamesKnown)
{
    auto& directory = tree.GetRoot().Directory();
    const auto receive = [&](const std::string& after, bool more, bool all) {
        (void)directory.NotePart({ .after = after, .next = after + "x", .more = more, .all = all }, false);
        return directory.ChildrenKnown();
    };
    EXPECT_FALSE(receive("", true, true));
    // A leaf was dropped, or the server refused a change.
    directory.SetChildrenKnown(false);
    EXPECT_FALSE(receive("x", false, true));

    EXPECT_FALSE(receive("", true, false)) << "something is mounted there";
    EXPECT_FALSE(receive("x", false, true));

    EXPECT_FALSE(receive("", true, true));
    (void)directory.NotePart({ .after = "x", .next = "", .more = false, .all = true }, true);
    EXPECT_FALSE(directory.ChildrenKnown()) << "outdated";

    EXPECT_FALSE(receive("", true, true));
    EXPECT_TRUE(receive("x", false, true));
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

    auto sent = AskServer(tree, FileSystem::RootInode, false, false, "", false);
    EXPECT_TRUE(sent.all);
    EXPECT_FALSE(sent.more);
    EXPECT_EQ(sent.names, (std::map<std::string, std::string> { { "0", "" }, { "1", "" }, { "2", "" }, { "dir", "" }, { "link", "nowhere" } }));

    CreateFiles(share, ResponseDirectoryJob::MaxEntries);
    sent = AskServer(tree, FileSystem::RootInode, false, false, "", false);
    EXPECT_TRUE(sent.more) << "too many";
    EXPECT_EQ(sent.next, "") << "from the beginning";
    EXPECT_TRUE(sent.names.empty());

    sent = AskServer(tree, 12345, false, false, "", false);
    EXPECT_FALSE(sent.all) << "there is none";
    EXPECT_FALSE(sent.more);
    tree.GetServerFiles().ForgetClient();
}

TEST(DirectoryInAdvanceTest, ServerSendsParts)
{
    const TempDir dir;
    const auto share = dir.Path() / "share";
    CreateFiles(share, (2 * ResponseDirectoryJob::MaxEntries) + 10);
    FileSystem::FileTree tree(std::filesystem::path(share), dir.Path() / "cache");

    std::map<std::string, std::string> names;
    std::string after;
    int parts = 0;
    for (bool more = true; more && parts < 10; ++parts) {
        const auto sent = AskServer(tree, FileSystem::RootInode, false, true, after, false);
        EXPECT_TRUE(sent.all);
        ASSERT_FALSE(sent.names.empty());
        EXPECT_GT(sent.names.begin()->first, after);
        EXPECT_EQ(sent.next, sent.more ? sent.names.rbegin()->first : after);
        names.insert(sent.names.begin(), sent.names.end());
        after = sent.next;
        more = sent.more;
        // The parts do not depend on the names before them.
        std::filesystem::remove(share / sent.names.begin()->first);
    }
    EXPECT_EQ(parts, 3);
    EXPECT_EQ(names.size(), (2 * ResponseDirectoryJob::MaxEntries) + 10);
    tree.GetServerFiles().ForgetClient();
}

// A listing asks for several at once.
TEST(DirectoryInAdvanceTest, PartsGoOnWhereTheLastOneEnded)
{
    const TempDir dir;
    const auto share = dir.Path() / "share";
    CreateFiles(share, (2 * ResponseDirectoryJob::MaxEntries) + 10);
    FileSystem::FileTree tree(std::filesystem::path(share), dir.Path() / "cache");
    const auto first = AskServer(tree, FileSystem::RootInode, false, true, "", false);
    const auto second = AskServer(tree, FileSystem::RootInode, false, true, "", true);
    EXPECT_EQ(second.after, first.next);
    EXPECT_GT(second.names.begin()->first, first.next);
    const auto third = AskServer(tree, FileSystem::RootInode, false, true, "", true);
    EXPECT_EQ(third.names.size(), 10U);
    EXPECT_TRUE(third.all);
    EXPECT_FALSE(third.more);
    const auto none = AskServer(tree, FileSystem::RootInode, false, true, "", true);
    EXPECT_FALSE(none.all) << "the server does not know where";
    EXPECT_TRUE(none.names.empty());
    tree.GetServerFiles().ForgetClient();
}

// One lookup in a directory with a million files must not make the server read them all.
TEST(DirectoryInAdvanceTest, NothingOfAHugeDirectory)
{
    const TempDir dir;
    const auto share = dir.Path() / "share";
    std::filesystem::create_directories(share);
    std::ofstream(share / "file") << "data";
    std::filesystem::create_directory(share / "links");
    for (std::size_t index = 0; index <= ResponseDirectoryJob::MaxNames; ++index) {
        std::filesystem::create_hard_link(share / "file", share / "links" / std::to_string(index));
    }
    FileSystem::FileTree tree(share / "links", dir.Path() / "cache");
    const auto sent = AskServer(tree, FileSystem::RootInode, false, true, "", false);
    EXPECT_FALSE(sent.all);
    EXPECT_FALSE(sent.more);
    EXPECT_TRUE(sent.names.empty());
    tree.GetServerFiles().ForgetClient();
}

// What is mounted there may be the client of this server: both would wait for each other.
TEST(DirectoryInAdvanceTest, MountPointsAreNotReadAhead)
{
    const TempDir dir;
    FileSystem::FileTree tree(std::filesystem::path("/"), dir.Path() / "cache");
    const auto inode = tree.GetServerFiles().IssueServerInode(tree.GetRoot().AddChild("proc", std::filesystem::file_type::directory, 0));
    const auto sent = AskServer(tree, inode, true, false, "", false);
    EXPECT_FALSE(sent.all);
    EXPECT_FALSE(sent.hasStatus);
    EXPECT_TRUE(sent.names.empty());
}

} // namespace FastTransport::Test

#endif // __linux__
