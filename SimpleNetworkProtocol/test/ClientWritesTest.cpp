#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <linux/fuse.h>
#include <memory>
#include <optional>
#include <string>
#include <sys/types.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileHandle.hpp"
#include "FileSystem/FlushTimesJob.hpp"
#include "FileSystem/NotifyInvalInodeJob.hpp"
#include "FileSystem/NotifySessionJob.hpp"
#include "FileSystem/RequestCopyRangeJob.hpp"
#include "FileSystem/RequestFlushJob.hpp"
#include "FileSystem/RequestFsyncJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestReleaseDirJob.hpp"
#include "FileSystem/RequestReleaseJob.hpp"
#include "FileSystem/RequestRenameJob.hpp"
#include "FileSystem/RequestSetAttrJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/ResponseFsyncInJob.hpp"
#include "FileSystem/ResponseOpenInJob.hpp"
#include "FileSystem/ResponseReleaseInJob.hpp"
#include "HeaderTypes.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestLog.hpp"
#include "SharedData.hpp"
#include "TestPacketSize.hpp"

using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::FlushTimesJob;
using FastTransport::TaskQueue::RequestCopyRangeJob;
using FastTransport::TaskQueue::RequestFlushJob;
using FastTransport::TaskQueue::RequestFsyncJob;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::TaskQueue::RequestLog;
using FastTransport::TaskQueue::RequestRenameJob;
using FastTransport::TaskQueue::RequestSetAttrJob;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::TaskQueue::ResponseFsyncInJob;
using FastTransport::Test::Attributes;
using FastTransport::Test::DirectoryMode;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::ServerInode;

// Regression guard: the application was told of the write, so a getattr reply
// from before it must show the new size, and an answer to an earlier write must
// not cut the file back.
TEST_F(MetadataCacheTest, OlderRepliesShowConfirmedWrites)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    file.Client().InvalidateAttributes();
    const auto write = [&](off_t offset) {
        ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, offset, FastTransport::Test::MakeWriteData(100))));
        EXPECT_EQ(session.Replies(), offset / 100) << "confirmed without the server and the cache file";
        scheduler.RunCacheTreeJobs(tree);
    };
    write(100);
    EXPECT_EQ(file.GetSize(), 200U);
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    const auto getattr = lastRequest;
    write(200);

    ReceiveWritten(1, 0, 200, 2);
    EXPECT_EQ(file.GetSize(), 300U) << "answer to the first write";
    ReceiveGetAttr(getattr, file, Attributes(FileMode, 200, 2));
    session.Replies();
    EXPECT_EQ(session.LastAttributes().attr.size, 300U);
    EXPECT_EQ(file.GetSize(), 300U);

    ReceiveWritten(2, 0, 300, 3);
    EXPECT_FALSE(file.Client().HasWritesInFlight());
    AskAttributes(file, Attributes(FileMode, 300, 3));
    EXPECT_TRUE(file.Client().GetCachedStat(InodeOf(file))) << "asked after the last write: kept";
}

// Every handle that was open reports a lost write once, on close or fsync.
TEST_F(MetadataCacheTest, EveryHandleReportsAFailedWriteOnce)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    FileHandle writer;
    FileHandle other;
    const auto flush = [&](FileHandle& handle) {
        Send(RequestFlushJob(session.NewRequest(), InodeOf(file), &handle));
        session.Replies();
        return session.LastError();
    };
    const auto fsync = [&](FileHandle& handle) {
        auto* const request = session.NewRequest();
        const auto syncId = scheduler.GetPendingSyncs().Add(request);
        EXPECT_TRUE(Send(RequestFsyncJob(scheduler.GetPendingSyncs(), syncId, InodeOf(file), &handle, false)));
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << syncId << InodeOf(file) << &handle << 0;
        Receive(ResponseFsyncInJob {}, message);
        session.Replies();
        return session.LastError();
    };
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    EXPECT_EQ(flush(writer), 0) << "close does not wait";
    ReceiveWritten(1, ENOSPC, 0, 0);

    EXPECT_EQ(flush(writer), -ENOSPC);
    EXPECT_EQ(flush(writer), 0);
    EXPECT_EQ(fsync(other), -ENOSPC);
    EXPECT_EQ(fsync(other), 0);
    FileHandle later;
    later.failedWritesSeen = file.Client().GetFailedWrites();
    EXPECT_EQ(fsync(later), 0);
}

// Only changes of the file itself are done ahead of other requests.
TEST_F(MetadataCacheTest, FsyncTakesItsOwnChangesAlong)
{
    RequestLog log;
    const auto attributes = Attributes(FileMode, 100, 1);
    auto& other = AddKnown("other", std::filesystem::file_type::regular, attributes);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, attributes);
    const auto write = [&](Leaf& leaf) {
        RequestWriteJob job(scheduler, session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10));
        const auto request = SendLogged(log, job);
        scheduler.RunCacheTreeJobs(tree);
        return request;
    };
    using Needed = std::vector<std::uint64_t>;
    EXPECT_EQ(Sync(log, file), std::nullopt) << "the server knows nothing of the client yet";
    tree.GetClientSession().GetRequestOrder().NoteDone(log.GetLastId());

    const auto own = write(file);
    EXPECT_EQ(Sync(log, file), std::nullopt) << "there is nothing to overtake";
    const auto first = write(other);
    EXPECT_EQ(Sync(log, file), std::nullopt) << "nothing before the write";
    const auto second = write(file);
    EXPECT_EQ(Sync(log, file), (Needed { own, second }));
    log.Answered(own);
    EXPECT_EQ(Sync(log, file), Needed { second });
    log.Answered(second);
    EXPECT_EQ(Sync(log, file), Needed {});
    EXPECT_EQ(Sync(log, other), std::nullopt);
    log.Answered(first);

    // Another name of the file may have changes too.
    auto twoNames = attributes;
    twoNames.st_nlink = 2;
    auto& linked = AddKnown("linked", std::filesystem::file_type::regular, twoNames);
    write(other);
    write(linked);
    EXPECT_EQ(Sync(log, linked), std::nullopt);

    // After a change of its name everything keeps its order.
    write(file);
    EXPECT_NE(Sync(log, file), std::nullopt);
    RequestRenameJob rename(session.NewRequest(), { .parent = FUSE_ROOT_ID, .name = "file", .newParent = FUSE_ROOT_ID, .newName = "new" }, 0);
    SendLogged(log, rename);
    EXPECT_EQ(Sync(log, file), std::nullopt);
}

// The client gave up waiting for the server (ClientTaskScheduler). An answer
// that comes later finds the handle closed and another request in its place.
TEST_F(MetadataCacheTest, FsyncIsAnsweredOnce)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    FileHandle handle;
    auto& pending = scheduler.GetPendingSyncs();
    const auto sent = pending.Add(session.NewRequest());
    const auto queued = pending.Add(session.NewRequest());
    EXPECT_TRUE(Send(RequestFsyncJob(pending, sent, InodeOf(file), &handle, false)));

    for (auto* const request : pending.TakeAll()) {
        fuse_reply_err(request, EIO);
    }
    EXPECT_EQ(session.Replies(), 2);

    EXPECT_FALSE(Send(RequestFsyncJob(pending, queued, InodeOf(file), nullptr, false))) << "nobody waits for it any more";
    MessageWriter message(FastTransport::Test::CreateBuffers(2));
    message << sent << InodeOf(file) << static_cast<FileHandle*>(nullptr) << 0;
    Receive(ResponseFsyncInJob {}, message);
    EXPECT_EQ(session.Replies(), 2);
}

// The server's system went down with writes it had answered but not written to
// its disk. A server that was only started anew has lost nothing.
TEST_F(MetadataCacheTest, UnsyncedWritesAreLostWithTheServersSystem)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    auto& synced = AddKnown("synced", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    FileHandle handle;
    auto& pending = scheduler.GetPendingSyncs();
    const auto boot = [&](const std::string& bootId) {
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << bootId << std::uint64_t { 0 } << std::uint64_t { 0 } << uid_t { 0 } << gid_t { 0 } << DirectoryMode << std::uint64_t { 2 } << std::uint64_t { 1 };
        Receive(FastTransport::TaskQueue::NotifySessionJob {}, message);
    };
    const auto write = [&](Leaf& leaf, std::uint64_t writeId) {
        EXPECT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
        ReceiveWritten(writeId, 0, 100, 2);
    };
    const auto answerSync = [&](Leaf& leaf, std::uint64_t syncId) {
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << syncId << InodeOf(leaf) << &handle << 0;
        Receive(ResponseFsyncInJob {}, message);
    };
    boot("first");
    write(file, 1);
    write(synced, 2);
    auto syncId = pending.Add(session.NewRequest());
    EXPECT_TRUE(Send(RequestFsyncJob(pending, syncId, InodeOf(synced), &handle, false)));
    answerSync(synced, syncId);
    syncId = pending.Add(session.NewRequest());
    EXPECT_TRUE(Send(RequestFsyncJob(pending, syncId, InodeOf(file), &handle, false)));
    write(file, 3); // after the fsync was sent: not covered
    answerSync(file, syncId);

    boot("first");
    EXPECT_EQ(file.Client().GetFailedWrites(), 0U);
    boot("second");
    EXPECT_EQ(file.Client().GetFailedWrites(), 1U);
    EXPECT_EQ(synced.Client().GetFailedWrites(), 0U);
    boot("third");
    EXPECT_EQ(file.Client().GetFailedWrites(), 1U) << "reported once";
}

// The new server does not do again what the last one had noted as done, though
// the data may not have reached the disk. Later requests it does again.
TEST_F(MetadataCacheTest, UnansweredWritesAreLostWithTheServersSystem)
{
    RequestLog log;
    scheduler.SetRequestLog(&log);
    const auto add = [&](const std::string& name) -> Leaf& { return AddKnown(name, std::filesystem::file_type::regular, Attributes(FileMode, 100, 1)); };
    auto& lost = add("lost");
    auto& twice = add("twice");
    auto& source = add("source");
    auto& copied = add("copied");
    auto& truncated = add("truncated");
    auto& last = add("last");
    auto& later = add("later");
    FileHandle handle;
    auto& pending = scheduler.GetPendingSyncs();
    const auto boot = [&](const std::string& bootId, std::uint64_t done) {
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << bootId << done << done << uid_t { 0 } << gid_t { 0 } << DirectoryMode << std::uint64_t { 2 } << std::uint64_t { 1 };
        Receive(FastTransport::TaskQueue::NotifySessionJob {}, message);
    };
    const auto write = [&](Leaf& leaf) {
        RequestWriteJob job(scheduler, session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10));
        const auto request = SendLogged(log, job);
        scheduler.RunCacheTreeJobs(tree);
        return request;
    };
    const auto answerSync = [&](std::uint64_t syncId) {
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << syncId << InodeOf(lost) << &handle << 0;
        Receive(ResponseFsyncInJob {}, message);
        session.Replies();
        return session.LastError();
    };
    boot("first", 0);
    write(lost);
    write(twice);
    write(twice);
    RequestCopyRangeJob copy(session.NewRequest(), { .inode = InodeOf(source), .file = RemoteFileId::Invalid, .offset = 0 }, { .inode = InodeOf(copied), .file = RemoteFileId::Invalid, .offset = 0 }, 10);
    SendLogged(log, copy);
    RequestSetAttrJob truncate(session.NewRequest(), InodeOf(truncated), Attributes(FileMode, 5, 1), FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, nullptr);
    SendLogged(log, truncate);
    const auto done = write(last);
    write(later);
    const auto waiting = pending.Add(session.NewRequest());
    EXPECT_TRUE(Send(RequestFsyncJob(pending, waiting, InodeOf(lost), &handle, false)));

    boot("first", done);
    for (const auto* leaf : { &lost, &twice, &source, &copied, &truncated, &last, &later }) {
        EXPECT_EQ(leaf->Client().GetFailedWrites(), 0U) << "only the server was started anew: " << leaf->GetName();
    }
    boot("second", done);
    for (const auto* leaf : { &lost, &twice, &copied, &truncated, &last }) {
        EXPECT_EQ(leaf->Client().GetFailedWrites(), 1U) << leaf->GetName();
    }
    EXPECT_EQ(source.Client().GetFailedWrites(), 0U);
    EXPECT_EQ(later.Client().GetFailedWrites(), 0U) << "it is written again";

    // The server answers the write without doing it, and syncs the file.
    ReceiveWritten(1, 0, 100, 2);
    EXPECT_EQ(answerSync(waiting), -EIO);
    const auto next = pending.Add(session.NewRequest());
    EXPECT_TRUE(Send(RequestFsyncJob(pending, next, InodeOf(lost), &handle, false)));
    EXPECT_EQ(answerSync(next), 0) << "reported once";
    scheduler.SetRequestLog(nullptr);
}

// With no unsynced bytes allowed the write itself gets the server's error.
TEST_F(MetadataCacheTest, SynchronousWriteGetsTheError)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    tree.GetClientSession().GetUnsyncedChanges().SetLimit(0);
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(session.Replies(), 0);
    ReceiveWritten(1, ENOSPC, 0, 0);
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), -ENOSPC);
    EXPECT_EQ(file.Client().GetFailedWrites(), 0U) << "it was reported";
}

// The kernel may forget the file while a confirmed write is on its way.
TEST_F(MetadataCacheTest, FileForgottenBeforeItsWriteIsAnswered)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const std::weak_ptr<Leaf> alive = file.shared_from_this();
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    scheduler.RunCacheTreeJobs(tree);
    file.ReleaseRef(file.GetNlookup());
    tree.GetRoot().RemoveChild("file");
    ASSERT_FALSE(alive.expired());
    ReceiveWritten(1, 0, 10, 2);
    EXPECT_TRUE(alive.expired());
}

// Times were sent for 25 files at a time, once a second: writing many small
// files queued them faster than that, and a file the kernel forgot meanwhile
// lost its times.
TEST_F(MetadataCacheTest, OneFlushSendsTheTimesOfEveryFile)
{
    constexpr int Files = 1000;
    const timespec mtime { .tv_sec = 100, .tv_nsec = 0 };
    std::vector<const Leaf*> files;
    for (int i = 0; i < Files; ++i) {
        auto& leaf = tree.GetRoot().AddOrReplaceChild("file" + std::to_string(i), std::filesystem::file_type::regular, 0, 1000U + static_cast<std::uint64_t>(i));
        leaf.AddServerLookup();
        leaf.Client().SetTimesLocally(nullptr, &mtime, mtime);
        files.push_back(&leaf);
    }

    ASSERT_TRUE(Send(FlushTimesJob(tree)));

    MessageReader reader(std::move(sent));
    MessageType type {};
    std::size_t count = 0;
    reader >> type >> count;
    EXPECT_EQ(type, MessageType::RequestSetTimes);
    EXPECT_EQ(count, static_cast<std::size_t>(Files));
    EXPECT_EQ(std::ranges::count_if(files, [](const Leaf* leaf) { return leaf->Client().HasPendingTimes(); }), 0);
    EXPECT_FALSE(tree.GetClientSession().HasPendingTimes());
    for (const auto* leaf : files) {
        leaf->ReleaseRef();
    }
}

// Every open waited for the server, one round trip even for a cached file.
TEST_F(MetadataCacheTest, KnownFileIsOpenedWithoutWaiting)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));

    const auto reader = Open(file, O_RDONLY);
    EXPECT_TRUE(reader.answered);
    EXPECT_EQ(reader.request, NoWaitingRequest) << "the server must not answer a request that has its reply";
    EXPECT_NE(reader.flags & FOPEN_KEEP_CACHE, 0U);
    EXPECT_NE(reader.flags & FOPEN_NOFLUSH, 0U);

    const auto writer = Open(file, O_RDWR);
    EXPECT_TRUE(writer.answered);
    EXPECT_EQ(writer.flags & FOPEN_NOFLUSH, 0U) << "close reports failed writes";
    EXPECT_NE(writer.remoteFile, reader.remoteFile);
    EXPECT_NE(static_cast<std::uint64_t>(writer.remoteFile) & FastTransport::FileSystem::ClientFileIdBit, 0U);
}

// The server may have freed its Leaf, or the name is another file's now.
TEST_F(MetadataCacheTest, UnknownOrDeletedFileIsOpenedByTheServer)
{
    const auto& unknown = tree.GetRoot().AddOrReplaceChild("unknown", std::filesystem::file_type::regular, 1, ServerInode + 1);
    const auto opened = Open(unknown, O_RDONLY);
    EXPECT_FALSE(opened.answered);
    EXPECT_NE(opened.request, NoWaitingRequest);
    EXPECT_EQ(opened.remoteFile, RemoteFileId::Invalid);

    const auto deleted = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1)).shared_from_this();
    tree.GetRoot().RemoveChild("file");
    EXPECT_FALSE(Open(*deleted, O_RDONLY).answered);
}

// The kernel keeps its pages over an open unless the data is someone else's.
TEST_F(MetadataCacheTest, OpenAfterAForeignChangeDropsTheKernelsPages)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto keeps = [&] { return (Open(file, O_RDONLY).flags & FOPEN_KEEP_CACHE) != 0; };
    AskAttributes(file, Attributes(FileMode, 100, 1));
    EXPECT_TRUE(keeps());

    AskAttributes(file, Attributes(FileMode, 100, 2));
    EXPECT_FALSE(keeps()) << "another mtime";
    EXPECT_TRUE(keeps()) << "that open has dropped them";

    MessageWriter message(FastTransport::Test::CreateBuffers(2));
    message << ServerInode << false;
    Receive(FastTransport::TaskQueue::NotifyInvalInodeJob {}, message);
    EXPECT_FALSE(keeps()) << "a notification";

    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    ReceiveWritten(1, 0, 100, 3);
    AskAttributes(file, Attributes(FileMode, 100, 3));
    EXPECT_TRUE(keeps()) << "an own write";
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    ReceiveWritten(2, ENOSPC, 0, 0);
    EXPECT_FALSE(keeps()) << "the kernel has bytes the server refused";
}

// After one refused open the next ones fail in open itself.
TEST_F(MetadataCacheTest, RefusedOpenMakesLaterOnesWait)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    ASSERT_TRUE(Open(file, O_RDONLY).answered);
    const int replies = session.Replies();
    MessageWriter refused(FastTransport::Test::CreateBuffers(2));
    refused << static_cast<fuse_req_t>(nullptr) << EACCES << ServerInode;
    Receive(FastTransport::TaskQueue::ResponseOpenInJob {}, refused);
    EXPECT_EQ(session.Replies(), replies) << "nobody waits for this answer";

    const auto opened = Open(file, O_RDONLY);
    ASSERT_FALSE(opened.answered);
    MessageWriter answer(FastTransport::Test::CreateBuffers(2));
    answer << opened.request << EACCES;
    Receive(FastTransport::TaskQueue::ResponseOpenInJob {}, answer);
    EXPECT_EQ(session.Replies(), replies + 1);
    EXPECT_EQ(session.LastError(), -EACCES);
}

// The kernel sends few releases at once. When they waited for the server,
// creates overtook them, and a server with 1024 descriptors ran out of them
// (xfstests generic/471).
TEST_F(MetadataCacheTest, CloseDoesNotWaitForTheServer)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    FileHandle handle;
    ASSERT_TRUE(Send(FastTransport::TaskQueue::RequestReleaseJob(session.NewRequest(), InodeOf(file), &handle)));
    EXPECT_EQ(session.Replies(), 1);
    ASSERT_TRUE(Send(FastTransport::TaskQueue::RequestReleaseDirJob(session.NewRequest(), FUSE_ROOT_ID, &handle)));
    EXPECT_EQ(session.Replies(), 2);

    MessageWriter message(FastTransport::Test::CreateBuffers(2));
    message << static_cast<fuse_req_t>(nullptr) << 0 << tree.GetClientSession().NewFileHandle(RemoteFileId::Invalid, 0);
    Receive(FastTransport::TaskQueue::ResponseReleaseInJob {}, message);
    EXPECT_EQ(session.Replies(), 2);
}

#endif // __linux__
