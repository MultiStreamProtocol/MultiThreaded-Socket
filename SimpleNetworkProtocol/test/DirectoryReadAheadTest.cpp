#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <utility>
#include <vector>

#include "DirectoryReadAhead.hpp"
#include "FileSystem/FuseNetworkJob.hpp"
#include "FileSystem/RequestOpenDirJob.hpp"
#include "FileSystem/ResponseDirectoryInJob.hpp"
#include "FileTree.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"

// While an application walks through a tree the client asks for the directories to come.

namespace FastTransport::Test {

namespace {
    using FileSystem::DirectoryReadAhead;
    using FileSystem::FileTree;
    using FileSystem::Leaf;
    using Names = std::vector<std::string>;

    class DirectoryReadAheadTest : public testing::Test {
    protected:
        static Leaf& Add(Leaf& parent, const std::string& name)
        {
            return parent.AddChild(std::filesystem::path(name), std::filesystem::file_type::directory, 0);
        }
        void Open(Leaf& directory) { ahead.NoteOpened(directory, now); }
        // All that may be asked for now.
        Names Take()
        {
            Names names;
            while (const auto directory = ahead.TakeNext()) {
                names.push_back(directory->GetName().native());
            }
            return names;
        }

        // NOLINTBEGIN(misc-non-private-member-variables-in-classes,cppcoreguidelines-non-private-member-variables-in-classes)
        FileTree tree { "/tmp/test", "/tmp/test/cache" };
        DirectoryReadAhead ahead;
        DirectoryReadAhead::Time now = std::chrono::steady_clock::now();
        // NOLINTEND(misc-non-private-member-variables-in-classes,cppcoreguidelines-non-private-member-variables-in-classes)
    };
} // namespace

TEST_F(DirectoryReadAheadTest, OnlyAWalkIsFollowed)
{
    auto& first = Add(tree.GetRoot(), "a");
    Add(tree.GetRoot(), "b");
    Add(first, "inner");
    tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 0);
    Open(tree.GetRoot());
    EXPECT_TRUE(Take().empty()) << "ls";
    (void)first.Directory().TakeListingTurn(); // as the open does
    Open(first);
    EXPECT_EQ(Take(), (Names { "inner", "b" })) << "in the order of a walk";
}

TEST_F(DirectoryReadAheadTest, GrowsWithEachDirectoryThatIsOpened)
{
    std::vector<Leaf*> directories;
    for (int index = 100; index < 400; ++index) {
        directories.push_back(&Add(tree.GetRoot(), std::to_string(index)));
    }
    Open(tree.GetRoot());
    (void)directories.front()->Directory().TakeListingTurn();
    Open(*directories.front());
    EXPECT_EQ(Take().size(), DirectoryReadAhead::FirstWindow);
    Open(*directories.at(1));
    const auto next = Take();
    EXPECT_EQ(next.size(), DirectoryReadAhead::FirstWindow + 1) << "twice as many are on their way";
    EXPECT_EQ(next.front(), "109");
    for (std::size_t index = 2; index < 20; ++index) {
        Open(*directories.at(index));
        (void)Take();
    }
    EXPECT_TRUE(Take().empty());
    Open(*directories.at(20));
    EXPECT_EQ(Take().size(), 1U) << "no more than MaxWindow";

    now += DirectoryReadAhead::Pause + std::chrono::seconds(1);
    Open(*directories.at(21));
    EXPECT_TRUE(Take().empty()) << "the walk is over";
}

TEST_F(DirectoryReadAheadTest, ManyEntriesStopIt)
{
    auto& first = Add(tree.GetRoot(), "a");
    auto& big = Add(tree.GetRoot(), "b");
    for (int index = 0; index < 20; ++index) {
        Add(tree.GetRoot(), "c" + std::to_string(index));
    }
    Open(tree.GetRoot());
    (void)first.Directory().TakeListingTurn();
    Open(first);
    const auto asked = Take();
    ASSERT_EQ(asked.front(), "b");
    for (std::size_t index = 0; index < DirectoryReadAhead::MaxEntries; ++index) {
        big.AddChild(std::to_string(index), std::filesystem::file_type::regular, 0);
    }
    ahead.NoteAnswered(big, true);
    ahead.NoteAnswered(*tree.GetRoot().FindChild(asked.at(1)), false);
    EXPECT_TRUE(Take().empty());
    Open(big);
    EXPECT_FALSE(Take().empty());
}

// Through the jobs: the directories are asked for right after the open, and those in them when
// the answer comes.
TEST_F(MetadataCacheTest, OpendirInAWalkAsksForOtherDirectories)
{
    ReceiveSession(Caller, DirectoryMode);
    auto& root = tree.GetRoot();
    auto& first = AddKnown("a", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    AddKnown("b", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    root.Directory().SetChildrenKnown(true);
    first.Directory().SetChildrenKnown(true);
    fuse_file_info fileInfo {};
    fileInfo.flags = O_DIRECTORY;
    ASSERT_TRUE(Send(TaskQueue::RequestOpenDirJob(session.NewRequest(), FUSE_ROOT_ID, &fileInfo)));
    EXPECT_EQ(next, nullptr);
    ASSERT_TRUE(Send(TaskQueue::RequestOpenDirJob(session.NewRequest(), InodeOf(first), &fileInfo)));
    const auto ahead = std::move(next);
    ASSERT_NE(ahead, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 100, *ahead));
    EXPECT_EQ(next, nullptr) << "there is no other";

    tree.GetClientSession().GetRequestOrder().NoteDone(lastRequest);
    const auto other = root.FindChild("b");
    Protocol::MessageWriter message(CreateBuffers(4));
    message << lastRequest << other->GetServerInode() << std::string() << true << 0 << other->GetServerInode();
    WriteAttributes(message, Attributes(DirectoryMode, 0, 9));
    message << true << std::string();
    message << true << std::string("inner") << 0 << std::uint64_t { 30 };
    WriteAttributes(message, Attributes(DirectoryMode, 0, 1));
    message << true << std::string() << false << true << false << std::string();
    Receive(TaskQueue::ResponseDirectoryInJob {}, message);
    EXPECT_TRUE(other->Directory().ChildrenKnown());
    const auto known = other->Client().GetCachedStat(InodeOf(*other));
    ASSERT_TRUE(known.has_value());
    EXPECT_EQ(known->st_mtim.tv_sec, 9) << "the server watches it now";
    EXPECT_EQ(scheduler.TakeRequests().size(), 1U) << "for b/inner";
}

// The first listing of a directory: what is in it is asked for together with the open.
TEST_F(MetadataCacheTest, OpendirBringsTheDirectory)
{
    ReceiveSession(Caller, DirectoryMode);
    tree.SetMetadataLifetime(std::chrono::seconds(0)); // nothing is kept
    fuse_file_info fileInfo {};
    fileInfo.flags = O_DIRECTORY;
    const int replies = session.Replies();
    EXPECT_FALSE(Send(TaskQueue::RequestOpenDirJob(session.NewRequest(), FUSE_ROOT_ID, &fileInfo)));
    const auto content = std::move(next);
    ASSERT_NE(content, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 100, *content));
    const auto open = std::move(next);
    ASSERT_NE(open, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 1, *open)) << "it does not begin again";
    EXPECT_EQ(session.Replies(), replies) << "the application waits";
    // Nobody answers.
}

} // namespace FastTransport::Test

#endif // __linux__
