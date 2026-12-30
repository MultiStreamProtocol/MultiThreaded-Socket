#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

#include "FileSystem/NotifyInvalEntryJob.hpp"
#include "FileSystem/RequestDirectoryJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestSetAttrJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/ResponseDirectoryInJob.hpp"
#include "FileSystem/ResponseGetAttrInJob.hpp"
#include "FileSystem/ResponseWriteInJob.hpp"
#include "InodeOf.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "SharedData.hpp"
#include "TestPacketSize.hpp"
#include "UnsyncedChanges.hpp"

using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::TaskQueue::RequestSetAttrJob;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::TaskQueue::ResponseGetAttrInJob;
using FastTransport::Test::Attributes;
using FastTransport::Test::Caller;
using FastTransport::Test::DirectoryMode;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::ServerInode;

// A new directory and a file in it, before the server knows of either.
TEST_F(MetadataCacheTest, FilesAreCreatedWithoutTheServer)
{
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().Directory().SetChildrenKnown(true);
    auto directory = MakeDirectory(FUSE_ROOT_ID, "dir");
    ASSERT_FALSE(directory.Empty());
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastEntry().attr.mode, DirectoryMode);
    EXPECT_EQ(session.LastEntry().attr.uid, Caller);
    EXPECT_EQ(session.LastEntry().attr.nlink, 2U);
    const auto& dir = *directory.leaf;
    EXPECT_EQ(session.LastEntry().nodeid, InodeOf(dir));

    auto created = CreateFile(InodeOf(dir), "file");
    ASSERT_FALSE(created.Empty());
    const auto& file = *created.leaf;
    EXPECT_NE(file.GetServerInode(), dir.GetServerInode());
    EXPECT_TRUE(IsMissing(InodeOf(dir), "other")) << "a new directory holds only what the client made";
    EXPECT_TRUE(file.Client().GetCachedStat(InodeOf(file)));
    EXPECT_TRUE(CreateFile(InodeOf(dir), "file").Empty()) << "the name is taken";
    EXPECT_FALSE(tree.GetClientSession().GetUnsyncedChanges().CanAddOther() && !tree.GetClientSession().IsNameChanging(dir, "file"));

    const auto fileInode = file.GetServerInode();
    ReceiveMade(std::move(directory), 0, dir.GetServerInode(), Attributes(DirectoryMode, 0, 1));
    ReceiveMade(std::move(created), 0, fileInode, Attributes(FileMode, 0, 5));
    EXPECT_FALSE(tree.GetClientSession().IsNameChanging(dir, "file"));
    EXPECT_EQ(file.GetServerInode(), fileInode);
    const auto known = file.Client().GetCachedStat(InodeOf(file));
    ASSERT_TRUE(known);
    EXPECT_EQ(known->st_mtim.tv_sec, 5) << "as the server has it"; // NOLINT(bugprone-unchecked-optional-access)
}

// Without all the client has to know, the server decides.
TEST_F(MetadataCacheTest, UnsureCreatesWaitForTheServer)
{
    tree.GetRoot().Directory().SetChildrenKnown(true);
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, "a").Empty()) << "whose files the server makes is not known";
    ReceiveSession(0, DirectoryMode | S_ISGID); // NOLINT(bugprone-signed-bitwise)
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, "a").Empty()) << "the group of the directory";
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().Directory().SetChildrenKnown(false);
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, "a").Empty()) << "the name may be taken";
    EXPECT_EQ(session.Replies(), 0);
    tree.GetRoot().Directory().NoteMissing("a");
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, std::string(300, 'x')).Empty());
    tree.GetClientSession().GetUnsyncedChanges().SetLimit(0);
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, "a").Empty()) << "synchronous";
    tree.GetClientSession().GetUnsyncedChanges().SetLimit(1000);
    EXPECT_FALSE(MakeDirectory(FUSE_ROOT_ID, "a").Empty());
}

// Regression: a create that waited for the server made the client forget the directory's mode,
// which the next one needs. So they all waited until the kernel asked for the attributes.
TEST_F(MetadataCacheTest, OneCreateByTheServerDoesNotSlowTheNext)
{
    ReceiveSession(Caller, DirectoryMode);
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    EXPECT_TRUE(CreateFile(InodeOf(directory), "a").Empty()) << "the name may be taken";
    EXPECT_FALSE(directory.Client().GetCachedStat(InodeOf(directory))) << "its times change";
    directory.Directory().SetChildrenKnown(true);
    EXPECT_FALSE(CreateFile(InodeOf(directory), "b").Empty());

    // Someone else may have changed the mode itself.
    directory.Client().InvalidateAttributes();
    EXPECT_TRUE(CreateFile(InodeOf(directory), "c").Empty());
    AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode | S_ISGID, 0, 1)); // NOLINT(bugprone-signed-bitwise)
    directory.Client().InvalidateTimes();
    EXPECT_TRUE(CreateFile(InodeOf(directory), "d").Empty()) << "the group of the directory";
}

// Regression: the content of a directory brings its mode too. It was thrown away if the client
// created a file meanwhile.
TEST_F(MetadataCacheTest, ContentOfADirectoryBringsItsModeDuringCreates)
{
    ReceiveSession(Caller, DirectoryMode);
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    const auto receive = [&](std::uint64_t request) {
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << request << directory.GetServerInode() << std::string() << true << 0 << directory.GetServerInode();
        WriteAttributes(message, Attributes(DirectoryMode, 0, 1));
        message << true << std::string() << false << true << false << std::string();
        Receive(FastTransport::TaskQueue::ResponseDirectoryInJob {}, message);
    };
    directory.Client().InvalidateAttributes();
    ASSERT_TRUE(Send(FastTransport::TaskQueue::RequestDirectoryJob(directory.shared_from_this())));
    const auto first = lastRequest;
    EXPECT_TRUE(CreateFile(InodeOf(directory), "a").Empty());
    receive(first);
    EXPECT_FALSE(directory.Client().GetCachedStat(InodeOf(directory))) << "the times may be from before the create";
    EXPECT_FALSE(CreateFile(InodeOf(directory), "b").Empty());

    ASSERT_TRUE(Send(FastTransport::TaskQueue::RequestDirectoryJob(directory.shared_from_this())));
    const auto second = lastRequest;
    directory.Client().InvalidateAttributes();
    receive(second);
    EXPECT_TRUE(CreateFile(InodeOf(directory), "c").Empty()) << "the mode may be from before the change";
}

TEST_F(MetadataCacheTest, NewFilesBelongToTheServersUser)
{
    constexpr uid_t ServerUser = 33;
    ReceiveSession(ServerUser, DirectoryMode);
    tree.GetRoot().Directory().SetChildrenKnown(true);
    ASSERT_FALSE(MakeDirectory(FUSE_ROOT_ID, "dir").Empty());
    session.Replies();
    EXPECT_EQ(session.LastEntry().attr.uid, ServerUser);
}

// The application was told that the file is there. It hears of the error from
// fsync or close, of the file or the directory.
TEST_F(MetadataCacheTest, RefusedCreateIsReportedLater)
{
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().Directory().SetChildrenKnown(true);
    auto created = CreateFile(FUSE_ROOT_ID, "file");
    ASSERT_FALSE(created.Empty());
    const auto file = created.leaf;
    ReceiveMade(std::move(created), ENOSPC, 0, {});
    EXPECT_EQ(file->Client().GetFailedWrites(), 1U);
    EXPECT_EQ(tree.GetRoot().Client().GetFailedWrites(), 1U);
    EXPECT_EQ(tree.GetRoot().FindChild("file"), nullptr);
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "file")) << "the server knows";
}

// Someone else made the file first: both have the one file, and the server's
// data is read where the client wrote none.
TEST_F(MetadataCacheTest, FileCreatedTwiceIsOneFile)
{
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().Directory().SetChildrenKnown(true);
    auto created = CreateFile(FUSE_ROOT_ID, "file");
    ASSERT_FALSE(created.Empty());
    const auto file = created.leaf;
    ReceiveMade(std::move(created), 0, ServerInode, Attributes(FileMode, 100, 5));
    EXPECT_EQ(file->GetServerInode(), ServerInode);
    EXPECT_EQ(tree.FindLeafByServerInode(ServerInode), file);
    ASSERT_EQ(tree.GetClientSession().GetOpenFiles().size(), 1U);
    EXPECT_EQ(tree.GetClientSession().GetOpenFiles().begin()->second.serverInode, ServerInode);
    EXPECT_EQ(file->GetSize(), 100U);
    EXPECT_FALSE(file->Client().GetCachedStat(InodeOf(*file))) << "asked again";
    EXPECT_EQ(file->Client().GetFailedWrites(), 0U);
}

TEST_F(MetadataCacheTest, RenameWithoutTheServer)
{
    ReceiveSession(0, DirectoryMode);
    auto& root = tree.GetRoot();
    AddKnown("old", std::filesystem::file_type::regular, Attributes(FileMode, 10, 1));
    EXPECT_TRUE(Rename(FUSE_ROOT_ID, "old", FUSE_ROOT_ID, "new", 0).Empty()) << "what is replaced is not known";
    EXPECT_EQ(session.Replies(), 0);

    AddKnown("old", std::filesystem::file_type::regular, Attributes(FileMode, 10, 1));
    root.Directory().SetChildrenKnown(true);
    const auto file = root.FindChild("old");
    auto change = Rename(FUSE_ROOT_ID, "old", FUSE_ROOT_ID, "new", 0);
    ASSERT_FALSE(change.Empty());
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(root.FindChild("new"), file);
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "old"));
    ReceiveRenamed(std::move(change), 0);
    EXPECT_EQ(root.FindChild("new"), file);
    EXPECT_FALSE(tree.GetClientSession().IsNameChanging(root, "new"));

    AddKnown("other", std::filesystem::file_type::regular, Attributes(FileMode, 20, 1));
    EXPECT_TRUE(Rename(FUSE_ROOT_ID, "new", FUSE_ROOT_ID, "other", RENAME_NOREPLACE).Empty()) << "the server refuses it";
    root.Directory().SetChildrenKnown(true);
    auto over = Rename(FUSE_ROOT_ID, "new", FUSE_ROOT_ID, "other", 0);
    ASSERT_FALSE(over.Empty());
    EXPECT_EQ(over.replaced->GetSize(), 20U);
    ReceiveRenamed(std::move(over), EACCES);
    EXPECT_EQ(root.FindChild("new"), file) << "back where the server has it";
    EXPECT_EQ(file->Client().GetFailedWrites(), 1U);
}

TEST_F(MetadataCacheTest, OnlyADirectoryKnownToBeEmptyIsRemovedAtOnce)
{
    ReceiveSession(0, DirectoryMode);
    auto& root = tree.GetRoot();
    auto& dir = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    EXPECT_TRUE(Remove(FUSE_ROOT_ID, "dir", true).Empty()) << "it may have entries";
    dir.Directory().SetChildrenKnown(true);
    root.Directory().SetChildrenKnown(true);
    const auto change = Remove(FUSE_ROOT_ID, "dir", true);
    ASSERT_FALSE(change.Empty());
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "dir"));
}

// chmod, chown, times and truncate, then a stat: none waits.
TEST_F(MetadataCacheTest, AttributesAreSetWithoutTheServer)
{
    ReceiveSession(0, DirectoryMode);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto set = [&](const struct stat& attr, int toSet) {
        auto change = Change(RequestSetAttrJob(session.NewRequest(), InodeOf(file), attr, toSet, RemoteFileId::Invalid, &scheduler));
        scheduler.RunCacheTreeJobs(tree);
        session.Replies();
        return change;
    };
    struct stat attr {};
    attr.st_mode = 0600;
    attr.st_uid = Caller;
    attr.st_size = 10;
    auto change = set(attr, FUSE_SET_ATTR_MODE | FUSE_SET_ATTR_UID | FUSE_SET_ATTR_SIZE | FUSE_SET_ATTR_MTIME_NOW); // NOLINT(bugprone-signed-bitwise)
    ASSERT_FALSE(change.Empty());
    EXPECT_TRUE(change.truncates);
    EXPECT_EQ(session.Replies(), 1);
    const auto reply = session.LastAttributes().attr;
    EXPECT_EQ(reply.mode, S_IFREG | 0600U); // NOLINT(bugprone-signed-bitwise)
    EXPECT_EQ(reply.uid, Caller);
    EXPECT_EQ(reply.size, 10U);
    EXPECT_GT(reply.mtime, 1U);
    EXPECT_EQ(file.GetSize(), 10U);
    EXPECT_FALSE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    session.Replies();
    EXPECT_EQ(session.LastAttributes().attr.size, 10U);

    MessageWriter refused(FastTransport::Test::CreateBuffers(2));
    refused << static_cast<fuse_req_t>(nullptr) << EPERM;
    ReceiveAnswer(ResponseGetAttrInJob {}, std::move(change), refused);
    EXPECT_FALSE(file.Client().GetCachedStat(InodeOf(file))) << "asked again";
    EXPECT_EQ(file.Client().GetFailedWrites(), 1U);

    const auto& special = AddKnown("special", std::filesystem::file_type::regular, Attributes(FileMode | S_ISUID, 100, 1)); // NOLINT(bugprone-signed-bitwise)
    EXPECT_TRUE(Change(RequestSetAttrJob(session.NewRequest(), InodeOf(special), attr, FUSE_SET_ATTR_UID, RemoteFileId::Invalid, &scheduler)).Empty()) << "the kernel of the server clears the bit"; // NOLINT(bugprone-signed-bitwise)
    ReceiveSession(Caller, DirectoryMode);
    const auto& foreign = AddKnown("foreign", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    EXPECT_TRUE(Change(RequestSetAttrJob(session.NewRequest(), InodeOf(foreign), attr, FUSE_SET_ATTR_MODE, RemoteFileId::Invalid, &scheduler)).Empty()) << "not the server's file"; // NOLINT(bugprone-signed-bitwise)
}

// A write, a truncate and a write on their way: answers to the earlier ones
// must not change the size, up or down.
TEST_F(MetadataCacheTest, SizeFollowsTheLastOwnChange)
{
    ReceiveSession(0, DirectoryMode);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto write = [&](off_t offset) {
        ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, offset, FastTransport::Test::MakeWriteData(100))));
        scheduler.RunCacheTreeJobs(tree);
    };
    const auto size = [&] {
        EXPECT_FALSE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid))) << "a stat after a write does not wait";
        session.Replies();
        return session.LastAttributes().attr.size;
    };
    write(900);
    EXPECT_EQ(size(), 1000U);
    EXPECT_GT(session.LastAttributes().attr.mtime, 1U);
    const struct stat attr {};
    auto truncated = Change(RequestSetAttrJob(session.NewRequest(), InodeOf(file), attr, FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, &scheduler)); // NOLINT(bugprone-signed-bitwise)
    ASSERT_FALSE(truncated.Empty());
    scheduler.RunCacheTreeJobs(tree);
    write(0);
    EXPECT_EQ(size(), 100U);
    ReceiveWritten(1, 0, 1000, 2);
    EXPECT_EQ(size(), 100U) << "answer to the first write";
    EXPECT_EQ(file.GetSize(), 100U);
    MessageWriter answer(FastTransport::Test::CreateBuffers(2));
    answer << static_cast<fuse_req_t>(nullptr) << 0 << InodeOf(file);
    WriteAttributes(answer, Attributes(FileMode, 0, 3));
    ReceiveAnswer(ResponseGetAttrInJob {}, std::move(truncated), answer);
    EXPECT_EQ(size(), 100U) << "answer to the truncate";
    ReceiveWritten(2, 0, 100, 4);
    EXPECT_EQ(size(), 100U);
    EXPECT_FALSE(file.Client().GetLocalSize());
}

// The answer to a write that made the file longer is here, and the shard has not
// heard of it: the next write and a stat must not see the old size.
TEST_F(MetadataCacheTest, SizeDoesNotWaitForTheShard)
{
    ReceiveSession(0, DirectoryMode);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto sizeAfterAnswer = [&](std::uint64_t writeId, off_t size) {
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << writeId << 0 << size << timespec { .tv_sec = 2, .tv_nsec = 0 };
        FastTransport::TaskQueue::ResponseWriteInJob job;
        job.InitReader(FastTransport::Protocol::MessageReader(message.GetWritedPackets()));
        job.ExecuteResponse(scheduler, {}, tree);
        const auto known = file.Client().GetCachedStat(InodeOf(file));
        return known ? known->st_size : -1;
    };
    file.Client().NoteWriteSent(1000, { .tv_sec = 2, .tv_nsec = 0 });
    FastTransport::FileSystem::UnsyncedChanges::Reply confirmed;
    const auto first = tree.GetClientSession().GetUnsyncedChanges().AddWrite(file.shared_from_this(), 900, 100, confirmed);
    file.Client().NoteNewestWrite(first);
    EXPECT_EQ(sizeAfterAnswer(first, 1000), 1000);
    ASSERT_EQ(file.GetSize(), 100U) << "the shard has not run";

    file.Client().NoteWriteSent(100, { .tv_sec = 3, .tv_nsec = 0 });
    EXPECT_EQ(file.Client().GetLocalSize(), 1000U) << "a write inside the file";
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(file.GetSize(), 1000U);
}

// An fsync has a truncate and a write done ahead of the order, so the answer to an
// earlier write comes last. Its size is an old one.
TEST_F(MetadataCacheTest, LateAnswerDoesNotChangeTheSize)
{
    ReceiveSession(0, DirectoryMode);
    const auto check = [&](const std::string& name, bool waits) {
        auto& file = AddKnown(name, std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
        const auto write = [&](off_t offset) {
            ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, offset, FastTransport::Test::MakeWriteData(100))));
            scheduler.RunCacheTreeJobs(tree);
        };
        const std::uint64_t first = waits ? 1 : 2;
        write(900);
        struct stat attr {};
        attr.st_size = 300;
        if (waits) {
            // The client does not know enough of the file to answer itself.
            file.Client().InvalidateAttributes();
        }
        auto truncated = Change(RequestSetAttrJob(session.NewRequest(), InodeOf(file), attr, FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, &scheduler)); // NOLINT(bugprone-signed-bitwise)
        scheduler.RunCacheTreeJobs(tree);
        ASSERT_EQ(truncated.Empty(), waits);
        if (waits) {
            ReceiveGetAttr(lastRequest, file, Attributes(FileMode, 300, 3));
        } else {
            MessageWriter answer(FastTransport::Test::CreateBuffers(2));
            answer << static_cast<fuse_req_t>(nullptr) << 0 << InodeOf(file);
            WriteAttributes(answer, Attributes(FileMode, 300, 3));
            ReceiveAnswer(ResponseGetAttrInJob {}, std::move(truncated), answer);
            write(0);
            ReceiveWritten(first + 1, 0, 300, 4);
        }
        ReceiveWritten(first, 0, 1000, 2);
        EXPECT_EQ(file.GetSize(), 300U) << name;
        const auto known = file.Client().GetCachedStat(InodeOf(file));
        EXPECT_TRUE(known);
        EXPECT_EQ(known ? known->st_size : -1, 300) << name;
    };
    check("waits", true);
    check("local", false);
}

// The server tells of a name the client has changed since: older news.
TEST_F(MetadataCacheTest, NotificationsDoNotUndoOwnChanges)
{
    ReceiveSession(0, DirectoryMode);
    auto& root = tree.GetRoot();
    root.Directory().SetChildrenKnown(true);
    const auto notify = [&](const std::string& name) {
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << static_cast<std::uint64_t>(FUSE_ROOT_ID) << name << false;
        Receive(FastTransport::TaskQueue::NotifyInvalEntryJob {}, message);
    };
    auto made = MakeDirectory(FUSE_ROOT_ID, "dir");
    ASSERT_FALSE(made.Empty());
    const auto directory = made.leaf;
    notify("dir");
    EXPECT_EQ(root.FindChild("dir"), directory);
    ReceiveMade(std::move(made), 0, directory->GetServerInode(), Attributes(DirectoryMode, 0, 1));
    notify("dir");
    EXPECT_EQ(root.FindChild("dir"), nullptr) << "someone else's change";
}

#endif // __linux__
