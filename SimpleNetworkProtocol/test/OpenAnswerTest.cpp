#include <gtest/gtest.h>

#ifdef __linux__

#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <linux/fuse.h>
#include <string>
#include <sys/types.h>
#include <utility>

#include "FileHandle.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "FileSystem/RequestOpenDirJob.hpp"
#include "FileSystem/ResponseCreateInJob.hpp"
#include "FileSystem/ResponseOpenDirInJob.hpp"
#include "FileSystem/ResponseOpenInJob.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "TestPacketSize.hpp"

using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::RemoteFileSystem;
using FastTransport::Test::Attributes;
using FastTransport::Test::FileMode;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::ServerInode;

namespace {

constexpr auto ServerFile = static_cast<RemoteFileId>(3); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
constexpr auto OtherServerFile = static_cast<RemoteFileId>(4); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)

// The server answers an open with the ID of the file only: how it was opened the
// client remembers itself.
class OpenAnswerTest : public MetadataCacheTest {
protected:
    // The file the kernel's handle stands for.
    static RemoteFileId FileOf(std::uint64_t handle)
    {
        return reinterpret_cast<const FileHandle*>(handle)->remoteFile; // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    }

    // What a server started anew will be told.
    void ExpectOpen(RemoteFileId remoteFile, std::uint64_t serverInode, int flags, bool directory)
    {
        const auto& files = tree.GetClientSession().GetOpenFiles();
        const auto file = files.find(remoteFile);
        ASSERT_NE(file, files.end());
        EXPECT_EQ(file->second.serverInode, serverInode);
        EXPECT_EQ(file->second.flags, flags);
        EXPECT_EQ(file->second.directory, directory);
    }
};

} // namespace

TEST_F(OpenAnswerTest, OpenKeepsItsFlags)
{
    const auto& file = tree.GetRoot().AddOrReplaceChild("unknown", std::filesystem::file_type::regular, 1, ServerInode + 1);

    const auto writer = Open(file, O_WRONLY);
    ASSERT_FALSE(writer.answered);
    MessageWriter written(FastTransport::Test::CreateBuffers(2));
    written << writer.request << 0 << ServerFile;
    Receive(FastTransport::TaskQueue::ResponseOpenInJob {}, written);
    ASSERT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), 0);
    EXPECT_EQ(FileOf(session.LastOpen().fh), ServerFile);
    EXPECT_EQ(session.LastOpen().open_flags & FOPEN_NOFLUSH, 0U) << "close reports failed writes";
    ExpectOpen(ServerFile, ServerInode + 1, O_WRONLY, false);

    const auto reader = Open(file, O_RDONLY);
    ASSERT_FALSE(reader.answered);
    MessageWriter read(FastTransport::Test::CreateBuffers(2));
    read << reader.request << 0 << OtherServerFile;
    Receive(FastTransport::TaskQueue::ResponseOpenInJob {}, read);
    ASSERT_EQ(session.Replies(), 2);
    EXPECT_EQ(FileOf(session.LastOpen().fh), OtherServerFile);
    EXPECT_NE(session.LastOpen().open_flags & FOPEN_NOFLUSH, 0U);
    ExpectOpen(OtherServerFile, ServerInode + 1, O_RDONLY, false);
}

// The kernel copies nothing into its page cache for a file nobody reads through.
TEST_F(OpenAnswerTest, OnlyWriteOnlyFilesAreWrittenDirectly)
{
    const auto& file = tree.GetRoot().AddOrReplaceChild("unknown", std::filesystem::file_type::regular, 1, ServerInode + 1);
    const auto isDirect = [&](int flags) {
        const auto opened = Open(file, flags);
        EXPECT_FALSE(opened.answered);
        MessageWriter answer(FastTransport::Test::CreateBuffers(2));
        answer << opened.request << 0 << ServerFile;
        Receive(FastTransport::TaskQueue::ResponseOpenInJob {}, answer);
        session.Replies();
        EXPECT_EQ(session.LastError(), 0);
        return (session.LastOpen().open_flags & FOPEN_DIRECT_IO) != 0;
    };
    const bool before = RemoteFileSystem::directWritesSafe.exchange(false);
    EXPECT_FALSE(isDirect(O_WRONLY)) << "an old kernel may keep stale pages";
    RemoteFileSystem::directWritesSafe = true;
    EXPECT_TRUE(isDirect(O_WRONLY));
    EXPECT_TRUE(isDirect(O_WRONLY | O_APPEND)); // NOLINT(bugprone-signed-bitwise)
    EXPECT_FALSE(isDirect(O_RDWR)) << "it may be mapped";
    EXPECT_FALSE(isDirect(O_RDONLY));
    RemoteFileSystem::directWritesSafe = before;
}

TEST_F(OpenAnswerTest, CreateKeepsItsFlags)
{
    constexpr int Flags = O_RDWR | O_CREAT; // NOLINT(bugprone-signed-bitwise)
    // The server has not said hello yet: the client cannot create it itself.
    ASSERT_TRUE(CreateFile(FUSE_ROOT_ID, "new").Empty());
    ASSERT_EQ(session.Replies(), 0);

    MessageReader request(std::move(sent));
    MessageType type {};
    std::uint64_t requestId = 0;
    std::uint64_t parent = 0;
    std::string name;
    std::int32_t flags = 0;
    mode_t mode = 0;
    request >> type >> requestId >> parent >> name >> flags >> mode;
    EXPECT_EQ(type, MessageType::RequestCreate);
    EXPECT_EQ(requestId, lastRequest);
    EXPECT_EQ(name, "new");
    EXPECT_EQ(flags, Flags);
    EXPECT_EQ(mode, FileMode);

    MessageWriter answer(FastTransport::Test::CreateBuffers(2));
    answer << requestId << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << name << 0 << static_cast<fuse_ino_t>(ServerInode);
    WriteAttributes(answer, Attributes(FileMode, 0, 1));
    answer << ServerFile;
    Receive(FastTransport::TaskQueue::ResponseCreateInJob {}, answer);
    ASSERT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), 0);
    EXPECT_EQ(FileOf(session.LastCreated().fh), ServerFile);
    ExpectOpen(ServerFile, ServerInode, Flags, false);
}

TEST_F(OpenAnswerTest, OpenDirKeepsItsFlags)
{
    fuse_file_info fileInfo {};
    fileInfo.flags = O_DIRECTORY;
    // What is in it is asked for first.
    ASSERT_FALSE(Send(FastTransport::TaskQueue::RequestOpenDirJob(session.NewRequest(), FUSE_ROOT_ID, &fileInfo)));
    ASSERT_NE(next, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 1, *std::exchange(next, nullptr)));
    ASSERT_NE(next, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 1, *std::exchange(next, nullptr)));

    MessageWriter answer(FastTransport::Test::CreateBuffers(2));
    answer << lastRequest << 0 << ServerFile;
    Receive(FastTransport::TaskQueue::ResponseOpenDirInJob {}, answer);
    ASSERT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), 0);
    EXPECT_EQ(FileOf(session.LastOpen().fh), ServerFile);
    ExpectOpen(ServerFile, FastTransport::FileSystem::RootInode, O_DIRECTORY, true);
}

#endif // __linux__
