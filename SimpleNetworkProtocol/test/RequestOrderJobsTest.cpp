#include <gtest/gtest.h>

#ifdef __linux__

#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/stat.h>
#include <utility>

#include "FileHandle.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestMknodJob.hpp"
#include "FileSystem/RequestReadDirPlusJob.hpp"
#include "FileSystem/RequestReadFileJob.hpp"
#include "FileSystem/RequestReleaseJob.hpp"
#include "FileSystem/RequestSetAttrJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "SharedData.hpp"

using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::TaskQueue::FuseNetworkJob;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::TaskQueue::RequestLookupJob;
using FastTransport::TaskQueue::RequestMknodJob;
using FastTransport::TaskQueue::RequestReadDirPlusJob;
using FastTransport::Test::Attributes;
using FastTransport::Test::Caller;
using FastTransport::Test::DirectoryMode;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::ServerInode;

namespace {

class RequestOrderJobsTest : public MetadataCacheTest {
protected:
    // Runs a request. Returns whether it may go ahead of others.
    bool Overtakes(FuseNetworkJob&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.SetRequestId(++last);
        EXPECT_TRUE(Send(std::move(job)));
        return job.Overtakes(); // NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved): Send leaves it
    }
    void AnswerAll() { tree.GetClientSession().GetRequestOrder().NoteDone(last); }
    bool LookupOvertakes(fuse_ino_t parent, const std::string& name) { return Overtakes(RequestLookupJob(session.NewRequest(), parent, std::string(name))); }
    bool GetAttrOvertakes(Leaf& leaf)
    {
        leaf.Client().InvalidateAttributes();
        return Overtakes(RequestGetAttrJob(session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid));
    }
    bool ReadOvertakes(Leaf& leaf)
    {
        return Overtakes(FastTransport::TaskQueue::RequestReadFileJob(nullptr, leaf.shared_from_this(), InodeOf(leaf), 4096, 0, 0, RemoteFileId::Invalid));
    }
    bool ReleaseOvertakes(const Leaf& leaf)
    {
        FileHandle handle;
        return Overtakes(FastTransport::TaskQueue::RequestReleaseJob(session.NewRequest(), InodeOf(leaf), &handle));
    }

    std::uint64_t last = 0; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

TEST_F(RequestOrderJobsTest, OnlyRequestsAboutOtherFilesOvertakeAWrite)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    auto& other = tree.GetRoot().AddOrReplaceChild("other", std::filesystem::file_type::regular, 100, ServerInode + 1);
    EXPECT_FALSE(ReadOvertakes(other)) << "nothing was answered yet";
    AnswerAll();
    EXPECT_TRUE(ReadOvertakes(other));

    EXPECT_FALSE(Overtakes(FastTransport::TaskQueue::RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    EXPECT_TRUE(ReadOvertakes(other));
    EXPECT_TRUE(GetAttrOvertakes(other));
    EXPECT_TRUE(ReleaseOvertakes(other));
    EXPECT_TRUE(LookupOvertakes(FUSE_ROOT_ID, "unknown"));
    EXPECT_FALSE(ReadOvertakes(file));
    EXPECT_FALSE(GetAttrOvertakes(file));
    EXPECT_FALSE(ReleaseOvertakes(file));
    EXPECT_FALSE(LookupOvertakes(FUSE_ROOT_ID, "file"));
    AnswerAll();
    EXPECT_TRUE(ReadOvertakes(file));
    EXPECT_TRUE(ReleaseOvertakes(file));
}

// A request that did not overtake others is not overtaken by the close of its file.
TEST_F(RequestOrderJobsTest, CloseDoesNotOvertakeARead)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    AnswerAll();
    EXPECT_FALSE(ReadOvertakes(file));
    EXPECT_FALSE(ReleaseOvertakes(file));
}

TEST_F(RequestOrderJobsTest, LookupsWaitForChangesOfTheName)
{
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().SetChildrenKnown(true);
    EXPECT_FALSE(ReadOvertakes(AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1))));
    AnswerAll();

    RequestMknodJob make(session.NewRequest(), FUSE_ROOT_ID, "dir", { .mode = DirectoryMode, .rdev = 0, .uid = Caller, .gid = Caller }, std::string());
    EXPECT_FALSE(Overtakes(std::move(make)));
    const auto directory = tree.GetRoot().FindChild("dir");
    ASSERT_NE(directory, nullptr);
    directory->SetChildrenKnown(false);
    EXPECT_FALSE(LookupOvertakes(InodeOf(*directory), "name")) << "the server does not have the directory";
    tree.GetRoot().SetChildrenKnown(false);
    EXPECT_TRUE(LookupOvertakes(FUSE_ROOT_ID, "unknown"));
    EXPECT_FALSE(Overtakes(RequestReadDirPlusJob(session.NewRequest(), FUSE_ROOT_ID, 4096, 0, RemoteFileId::Invalid))) << "it would not have the new name";
}

// Whether the server can open a file depends on the directories above it.
TEST_F(RequestOrderJobsTest, NothingOvertakesAChangeOfAccess)
{
    const auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    auto& other = tree.GetRoot().AddOrReplaceChild("other", std::filesystem::file_type::regular, 100, ServerInode + 1);
    EXPECT_FALSE(ReadOvertakes(other));
    AnswerAll();
    struct stat attributes {};
    attributes.st_mode = 0700;
    EXPECT_FALSE(Overtakes(FastTransport::TaskQueue::RequestSetAttrJob(session.NewRequest(), InodeOf(directory), attributes, FUSE_SET_ATTR_MODE, RemoteFileId::Invalid, &scheduler)));
    EXPECT_FALSE(ReadOvertakes(other));
    AnswerAll();
    EXPECT_TRUE(ReadOvertakes(other));
}

// The listing overtook a write to a file in it: the kernel must not take the
// old size from it.
TEST_F(RequestOrderJobsTest, ListingDoesNotTellOldAttributes)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    EXPECT_FALSE(ReadOvertakes(file));
    AnswerAll();
    EXPECT_FALSE(Overtakes(FastTransport::TaskQueue::RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(500))));
    const auto lookups = file.GetNlookup();
    const auto serverLookups = file.GetServerLookups();

    ReceiveReadDirPlus("file", Attributes(FileMode, 100, 1));
    EXPECT_EQ(file.GetNlookup(), lookups) << "the kernel got the name only";
    EXPECT_EQ(file.GetServerLookups(), serverLookups);
    const auto forgets = tree.TakeServerForgets(10);
    ASSERT_EQ(forgets.size(), 1U) << "the server counted a lookup";
    EXPECT_EQ(forgets.front().serverInode, ServerInode);

    AnswerAll();
    ReceiveReadDirPlus("file", Attributes(FileMode, 500, 2));
    EXPECT_EQ(file.GetNlookup(), lookups + 1);
}

#endif // __linux__
