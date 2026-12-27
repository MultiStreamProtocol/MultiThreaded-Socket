#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <chrono>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <utility>

#include "FileHelpers.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/ResponseUnlinkInJob.hpp"
#include "FileTree.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteServers.hpp"
#include "UDPQueue.hpp"
#include "jprocess.hpp"

using namespace std::chrono_literals;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::TaskQueue::ResponseUnlinkInJob;
using FastTransport::Test::Attributes;
using FastTransport::Test::Check;
using FastTransport::Test::DirectoryMode;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::RunWithSlowServer;
using FastTransport::Test::SlowServer;
using FastTransport::Test::WaitFor;

namespace {

// A process stands in `directory` while another one removes it. It must still
// see the directory's attributes and get out of it, as on a local file system.
bool LeaveRemovedDirectory(const std::filesystem::path& directory, const std::function<bool()>& remove, std::chrono::milliseconds wait)
{
    jprocess inside([&] -> bool {
        if (!Check(chdir(directory.c_str()) == 0, "chdir into the directory")) {
            return false;
        }
        jprocess other(remove);
        if (!Check(other.join(), "the removal")) {
            return false;
        }
        std::this_thread::sleep_for(wait);
        struct stat status {};
        const bool attributes = Check(stat(".", &status) == 0 && S_ISDIR(status.st_mode) && status.st_nlink == 0, "stat of the removed directory"); // NOLINT(bugprone-signed-bitwise)
        return Check(chdir("..") == 0, "chdir out of the removed directory") && attributes;
    });
    return inside.join();
}

bool MakeAndLeave(const std::filesystem::path& directory, std::chrono::milliseconds wait)
{
    return Check(mkdir(directory.c_str(), 0777) == 0, "mkdir")
        && LeaveRemovedDirectory(directory, [&directory] { return rmdir(directory.c_str()) == 0; }, wait);
}

class RemovedDirectoryJobsTest : public MetadataCacheTest {
protected:
    // Whether the server is asked.
    bool AskFor(const Leaf& leaf)
    {
        return Send(RequestGetAttrJob(session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid));
    }
    // The client answered with the directory's last attributes.
    void ExpectRemoved()
    {
        session.Replies();
        EXPECT_EQ(session.LastError(), 0);
        const auto attributes = session.LastAttributes().attr;
        EXPECT_EQ(attributes.mode, DirectoryMode);
        EXPECT_EQ(attributes.mtime, 5U);
        EXPECT_EQ(attributes.nlink, 0U);
    }
    void ExpectNotFound()
    {
        session.Replies();
        EXPECT_EQ(session.LastError(), -ENOENT);
    }
};

} // namespace

// What the tests below expect of the mount.
TEST(RemovedDirectoryTest, LocalFileSystem)
{
    EXPECT_TRUE(MakeAndLeave("/tmp/removed_directory_local", 0ms));
}

TEST(RemovedDirectoryTest, Leave)
{
    RunWithSlowServer("removed_dir", 53000, [](SlowServer& setup) { return MakeAndLeave(setup.mount / "dir", 0ms); });
}

// Regression: once the kernel asked for the attributes again, the server did
// not find the directory, and even chdir("..") failed with ENOENT (xfstests
// generic/011). As root only: else the kernel does not check permissions.
TEST(RemovedDirectoryTest, LeaveWithExpiredAttributes)
{
    RunWithSlowServer("removed_dir_expired", 53300, [](SlowServer& setup) {
        setup.tree.SetMetadataLifetime(100ms);
        return MakeAndLeave(setup.mount / "dir", 1500ms);
    });
}

TEST(RemovedDirectoryTest, RemovedOnTheServer)
{
    RunWithSlowServer("removed_dir_server", 53600, [](SlowServer& setup) {
        setup.tree.SetMetadataLifetime(100ms); // the kernel asks again
        const auto directory = setup.mount / "dir";
        std::filesystem::create_directory(setup.server / "dir");
        const auto remove = [&] {
            return rmdir((setup.server / "dir").c_str()) == 0 && WaitFor([&] { return !std::filesystem::exists(directory); });
        };
        return LeaveRemovedDirectory(directory, remove, 1500ms);
    });
}

TEST_F(RemovedDirectoryJobsTest, AnsweredWithoutTheServer)
{
    ReceiveSession(0, DirectoryMode);
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 5));
    // An entry of it was removed: the client has dropped the attributes.
    directory.Client().InvalidateAttributes();
    const auto change = Remove(FUSE_ROOT_ID, "dir", true);
    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << lastRequest << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::string("dir") << 0;
    ASSERT_TRUE(change.Empty()) << "it may have entries: the client waits";
    Receive(ResponseUnlinkInJob {}, message);

    EXPECT_FALSE(AskFor(directory));
    ExpectRemoved();
}

TEST_F(RemovedDirectoryJobsTest, AnsweredBeforeTheServerRemovedIt)
{
    ReceiveSession(0, DirectoryMode);
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 5));
    directory.SetChildrenKnown(true);
    auto change = Remove(FUSE_ROOT_ID, "dir", true);
    ASSERT_FALSE(change.Empty());
    EXPECT_FALSE(AskFor(directory));
    ExpectRemoved();

    // The server refuses: it is there after all.
    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << NoWaitingRequest << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::string("dir") << EACCES;
    ReceiveAnswer(ResponseUnlinkInJob {}, std::move(change), message);
    EXPECT_TRUE(AskFor(directory));
}

// It may have been moved: only the server knows.
TEST_F(RemovedDirectoryJobsTest, RemovedBySomeoneElse)
{
    const auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 5));
    tree.GetRoot().RemoveChild("dir");
    ASSERT_TRUE(AskFor(directory));
    ReceiveGetAttrError(lastRequest, ENOENT);
    ExpectRemoved();

    ASSERT_TRUE(AskFor(directory));
    ReceiveGetAttrError(lastRequest, EIO);
    session.Replies();
    EXPECT_EQ(session.LastError(), -EIO);

    ASSERT_TRUE(AskFor(directory));
    ReceiveGetAttr(lastRequest, directory, Attributes(DirectoryMode, 0, 6));
    session.Replies();
    EXPECT_EQ(session.LastAttributes().attr.nlink, 1U);
    EXPECT_EQ(session.LastAttributes().attr.mtime, 6U);
}

TEST_F(RemovedDirectoryJobsTest, KnownFromAListingOnly)
{
    ReceiveReadDirPlus("dir", Attributes(DirectoryMode, 0, 5));
    const auto directory = tree.GetRoot().FindChild("dir");
    ASSERT_NE(directory, nullptr);
    tree.GetRoot().RemoveChild("dir");
    ASSERT_TRUE(AskFor(*directory));
    ReceiveGetAttrError(lastRequest, ENOENT);
    ExpectRemoved();
}

TEST_F(RemovedDirectoryJobsTest, OthersAreNotFound)
{
    const auto& there = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 5));
    tree.SetMetadataLifetime(0ms);
    ASSERT_TRUE(AskFor(there));
    ReceiveGetAttrError(lastRequest, ENOENT);
    ExpectNotFound();

    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 0, 5));
    tree.GetRoot().RemoveChild("file");
    ASSERT_TRUE(AskFor(file));
    ReceiveGetAttrError(lastRequest, ENOENT);
    ExpectNotFound();
}

#endif // __linux__
