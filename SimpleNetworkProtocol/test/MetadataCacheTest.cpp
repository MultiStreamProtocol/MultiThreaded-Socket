#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <map>
#include <string>
#include <sys/stat.h>
#include <utility>
#include <vector>

#include "FileSystem/NotifyInvalAllJob.hpp"
#include "FileSystem/RequestCreateJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestGetXattrJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestMknodJob.hpp"
#include "FileSystem/RequestReadlinkJob.hpp"
#include "FileSystem/RequestSetAttrJob.hpp"
#include "FileSystem/RequestSetXattrJob.hpp"
#include "FileSystem/RequestUnlinkJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/ResponseLookupInJob.hpp"
#include "FileSystem/ResponseReadlinkInJob.hpp"
#include "FuseRequestTracker.hpp"
#include "HeaderTypes.hpp"
#include "InodeOf.hpp"
#include "LocalChanges.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "SharedData.hpp"
#include "TestPacketSize.hpp"
#include "Xattr.hpp"

using namespace std::chrono_literals;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::NotifyInvalAllJob;
using FastTransport::TaskQueue::RequestCreateJob;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::TaskQueue::RequestLookupJob;
using FastTransport::TaskQueue::RequestMknodJob;
using FastTransport::TaskQueue::RequestSetAttrJob;
using FastTransport::TaskQueue::RequestUnlinkJob;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::TaskQueue::ResponseLookupInJob;
using FastTransport::Test::Attributes;
using FastTransport::Test::Caller;
using FastTransport::Test::DataSize;
using FastTransport::Test::DirectoryMode;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::ServerInode;

// Cached attributes were trusted until a notification dropped them. One lost
// notification left them stale for good.
TEST_F(MetadataCacheTest, ExpiredAttributesAreAskedFromTheServer)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));

    EXPECT_FALSE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    EXPECT_GE(session.Replies(), 1);

    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
}

// `ls -l` asks for the extended attributes of each file it lists: that was a
// round trip per file.
TEST_F(MetadataCacheTest, ListedFileWithoutXattrsIsNotAskedAbout)
{
    using FastTransport::TaskQueue::NoXattrsFlag;
    using FastTransport::TaskQueue::RequestGetXattrJob;
    using FastTransport::TaskQueue::RequestSetXattrJob;
    const auto attributes = Attributes(FileMode, 100, 1);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, attributes);
    const auto asks = [&](const char* name) { return Send(RequestGetXattrJob(session.NewRequest(), InodeOf(file), name, 100, true)); };
    EXPECT_TRUE(asks("")) << "nothing is known";
    ReceiveReadDirPlus("file", attributes);
    EXPECT_TRUE(asks("")) << "it has some";

    ReceiveReadDirPlus("file", attributes, NoXattrsFlag);
    EXPECT_FALSE(asks(""));
    EXPECT_FALSE(asks("user.a"));
    EXPECT_GE(session.Replies(), 2);

    // As a notification of someone else's change does.
    file.Client().InvalidateAttributes();
    EXPECT_TRUE(asks(""));

    ReceiveReadDirPlus("file", attributes, NoXattrsFlag);
    EXPECT_TRUE(Send(RequestSetXattrJob(session.NewRequest(), InodeOf(file), "user.a", "value", 0)));
    EXPECT_TRUE(asks("user.a")) << "the client's own change";

    ReceiveReadDirPlus("file", attributes, NoXattrsFlag);
    EXPECT_FALSE(asks("user.a"));
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(asks("user.a"));
}

// Regression: the client's time was finer than that of file systems. The mtime
// it gave a new file was later than the ctime the server's file system set.
TEST_F(MetadataCacheTest, TimesAreNotAheadOfTheFileSystem)
{
    constexpr int Times = 1000;
    int ahead = 0;
    for (int i = 0; i < Times; ++i) {
        const timespec now = FastTransport::TaskQueue::LocalChanges::Now();
        timespec later {};
        clock_gettime(CLOCK_REALTIME_COARSE, &later);
        if (std::pair(later.tv_sec, later.tv_nsec) < std::pair(now.tv_sec, now.tv_nsec)) {
            ++ahead;
        }
    }
    EXPECT_EQ(ahead, 0);
}

TEST_F(MetadataCacheTest, TargetOfALinkIsKept)
{
    using FastTransport::TaskQueue::RequestReadlinkJob;
    using FastTransport::TaskQueue::ResponseReadlinkInJob;
    auto attributes = Attributes(S_IFLNK | 0777, 6, 1); // NOLINT(bugprone-signed-bitwise)
    auto& link = AddKnown("link", std::filesystem::file_type::symlink, attributes);
    const auto asks = [&] { return Send(RequestReadlinkJob(session.NewRequest(), InodeOf(link))); };
    const auto learn = [&] {
        EXPECT_TRUE(asks());
        MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << lastRequest << InodeOf(link) << 0 << std::string("target");
        Receive(ResponseReadlinkInJob {}, message);
        EXPECT_GE(session.Replies(), 1);
    };
    learn();
    EXPECT_FALSE(asks());

    link.Client().UpdateAttributes(attributes);
    EXPECT_FALSE(asks()) << "the same link";
    attributes.st_mtim.tv_sec = 2;
    link.Client().UpdateAttributes(attributes);
    EXPECT_TRUE(asks()) << "another link has the name";

    learn();
    link.Client().InvalidateAttributes();
    EXPECT_TRUE(asks());

    link.Client().UpdateAttributes(attributes);
    learn();
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(asks());
}

// Regression: `ls -l` waited for a round trip per link.
TEST_F(MetadataCacheTest, ListingBringsTheTargetsOfLinks)
{
    using FastTransport::TaskQueue::RequestReadDirPlusJob;
    using FastTransport::TaskQueue::RequestReadlinkJob;
    const auto attributes = Attributes(S_IFLNK | 0777, 6, 1); // NOLINT(bugprone-signed-bitwise)
    const auto list = [&] { ASSERT_TRUE(Send(RequestReadDirPlusJob(session.NewRequest(), FUSE_ROOT_ID, 4096, 0, nullptr))); };
    list();
    ReceiveListed("link", attributes, 0, "target");
    auto& link = *tree.GetRoot().FindChild("link");
    EXPECT_FALSE(Send(RequestReadlinkJob(session.NewRequest(), InodeOf(link))));
    ASSERT_NE(link.Client().GetLinkTarget(), nullptr);
    EXPECT_EQ(*link.Client().GetLinkTarget(), "target");

    // Another link got the name while the answer was on its way.
    list();
    link.Client().InvalidateAttributes();
    ReceiveListed("link", attributes, 0, "target");
    EXPECT_TRUE(Send(RequestReadlinkJob(session.NewRequest(), InodeOf(link))));
}

// Without a reply the application hangs, and an empty one ends the listing.
TEST_F(MetadataCacheTest, BadListingIsAnError)
{
    ASSERT_TRUE(Send(FastTransport::TaskQueue::RequestReadDirPlusJob(session.NewRequest(), FUSE_ROOT_ID, 4096, 0, nullptr)));
    const auto replies = session.Replies();
    MessageWriter message(FastTransport::Test::CreateBuffers(2));
    message << lastRequest << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::uint32_t { 1000000 };
    Receive(FastTransport::TaskQueue::ResponseReadDirPlusInJob {}, message);
    EXPECT_EQ(session.Replies(), replies + 1);
}

// Regression: the root's were always asked from the server. With default_permissions
// the kernel needs them for any path, so without the server nothing worked.
TEST_F(MetadataCacheTest, AttributesOfTheRootAreKept)
{
    const auto asks = [this] { return Send(RequestGetAttrJob(session.NewRequest(), FUSE_ROOT_ID, RemoteFileId::Invalid)); };
    auto known = Attributes(DirectoryMode, 0, 1);
    EXPECT_TRUE(asks());
    tree.GetRoot().Client().UpdateAttributes(known);
    EXPECT_FALSE(asks());
    EXPECT_GE(session.Replies(), 1);

    // The client changes the directory, and does not know how it will look.
    EXPECT_TRUE(Send(RequestMknodJob(session.NewRequest(), FUSE_ROOT_ID, "fifo", { .mode = S_IFIFO | 0600, .rdev = 0, .uid = Caller, .gid = Caller }, std::string()))); // NOLINT(bugprone-signed-bitwise)
    EXPECT_TRUE(asks());
    tree.GetRoot().Client().UpdateAttributes(known);
    EXPECT_TRUE(Send(RequestUnlinkJob(session.NewRequest(), FUSE_ROOT_ID, "fifo", false)));
    EXPECT_TRUE(asks());
}

// The kernel's times are answered from the cached attributes too: with
// expired ones they go to the server.
TEST_F(MetadataCacheTest, TimesOfAFileWithExpiredAttributesGoToTheServer)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto times = Attributes(FileMode, 100, 2);
    constexpr int KernelTimes = FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_CTIME; // NOLINT(bugprone-signed-bitwise)

    EXPECT_FALSE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), times, KernelTimes, RemoteFileId::Invalid, nullptr)));
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), times, KernelTimes, RemoteFileId::Invalid, nullptr)));
}

// The same for a name missing from a directory the client made: a file
// someone else created there stayed missing if its notification was lost.
TEST_F(MetadataCacheTest, NamesOfADirectoryExpire)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.Directory().SetChildrenKnown(true);

    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "missing")));
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "missing")));
}

// A file grew on the server while the client kept its Leaf. The lookup reply
// refreshed the attributes but not the Leaf's size, so the next getattr and
// every read went by the old size.
TEST_F(MetadataCacheTest, LookupReplyTakesTheNewSize)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));

    tree.SetMetadataLifetime(0ms);
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "file")));
    tree.SetMetadataLifetime(1h);
    ReceiveLookup(lastRequest, "file", ServerInode, Attributes(FileMode, 5000, 2));

    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(file.GetSize(), 5000U);
    const auto cached = file.Client().GetCachedStat(InodeOf(file));
    EXPECT_EQ(cached.value_or(Attributes(FileMode, 0, 0)).st_size, 5000);
}

// A write on its way to the server will bring the size: a lookup reply from
// before it must not cut the file back meanwhile.
TEST_F(MetadataCacheTest, LookupReplyDoesNotUndoAWriteInFlight)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 5000, 1));
    file.Client().InvalidateAttributes();

    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "file")));
    const auto lookup = lastRequest;
    auto* const write = session.NewRequest();
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(5000))));
    ReceiveLookup(lookup, "file", ServerInode, Attributes(FileMode, 100, 1));
    EXPECT_EQ(file.GetSize(), 5000U);
}

TEST_F(MetadataCacheTest, ListedFileNeedsNoGetAttr)
{
    const auto attributes = Attributes(FileMode, 100, 5);
    ReceiveReadDirPlus("file", attributes);
    auto& file = *tree.GetRoot().FindChild("file");
    // The kernel asks after a read: it changes the atime.
    EXPECT_FALSE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    const auto known = file.Client().GetCachedStat(InodeOf(file));
    ASSERT_TRUE(known);
    // NOLINTBEGIN(bugprone-unchecked-optional-access)
    EXPECT_EQ(known->st_size, 100);
    EXPECT_EQ(known->st_mtim.tv_sec, 5);
    EXPECT_EQ(known->st_mode, FileMode);
    // NOLINTEND(bugprone-unchecked-optional-access)

    auto device = Attributes(S_IFCHR | 0600, 0, 5); // NOLINT(bugprone-signed-bitwise)
    device.st_rdev = 0x103;
    ReceiveReadDirPlus("null", device);
    auto& null = *tree.GetRoot().FindChild("null");
    const auto knownDevice = null.Client().GetCachedStat(InodeOf(null));
    ASSERT_TRUE(knownDevice);
    EXPECT_EQ(knownDevice->st_rdev, 0x103U); // NOLINT(bugprone-unchecked-optional-access)

    ReceiveReadDirPlus("dir", Attributes(DirectoryMode, 0, 5));
    auto& directory = *tree.GetRoot().FindChild("dir");
    EXPECT_FALSE(directory.Client().GetCachedStat(InodeOf(directory)).has_value()) << "nobody watches it";
    EXPECT_FALSE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(directory), RemoteFileId::Invalid))) << "for a second";
    directory.Client().InvalidateAttributes();
    EXPECT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(directory), RemoteFileId::Invalid)));
}

// A listing that is older than the client's own change says nothing.
TEST_F(MetadataCacheTest, OldListingDoesNotReplaceTheAttributes)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 5));
    ASSERT_TRUE(Send(FastTransport::TaskQueue::RequestReadDirPlusJob(session.NewRequest(), FUSE_ROOT_ID, 4096, 0, nullptr)));
    auto own = Attributes(S_IFREG | 0600, 100, 6); // NOLINT(bugprone-signed-bitwise)
    file.Client().SetAttributesLocally(own);
    ReceiveListed("file", Attributes(FileMode, 100, 5), 0, "");
    const auto known = file.Client().GetCachedStat(InodeOf(file));
    ASSERT_TRUE(known);
    EXPECT_EQ(known->st_mode, own.st_mode); // NOLINT(bugprone-unchecked-optional-access)
}

// The same through a directory listing.
TEST_F(MetadataCacheTest, ReadDirPlusTakesTheNewSize)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    ReceiveReadDirPlus("file", Attributes(FileMode, 5000, 1));

    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(file.GetSize(), 5000U);
}

// stat of a directory is on its way when a file is created in it. The reply
// predates the create: caching it brought the old mtime back, and no
// notification follows a change of the client's own.
TEST_F(MetadataCacheTest, GetAttrReplyFromBeforeAnOwnChangeIsNotCached)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.Client().InvalidateAttributes();

    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(directory), RemoteFileId::Invalid)));
    const auto before = lastRequest;
    auto* const create = session.NewRequest();
    ASSERT_TRUE(Send(RequestCreateJob(create, InodeOf(directory), "new", fuse_file_info {}, RequestCreateJob::Params { .mode = FileMode, .uid = 0, .gid = 0 })));
    ReceiveGetAttr(before, directory, Attributes(DirectoryMode, 0, 1));
    EXPECT_FALSE(directory.Client().GetAttributes().has_value());

    // A getattr sent after the change is cached.
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(directory), RemoteFileId::Invalid)));
    ReceiveGetAttr(lastRequest, directory, Attributes(DirectoryMode, 0, 2));
    EXPECT_EQ(directory.Client().GetCachedStat(InodeOf(directory)).value_or(Attributes(DirectoryMode, 0, 0)).st_mtim.tv_sec, 2);

    fuse_reply_err(FUSE_UNTRACK(create), EIO);
}

TEST_F(MetadataCacheTest, LookupReplyFromBeforeAnOwnChangeIsNotCached)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.Client().InvalidateAttributes();

    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "dir")));
    const auto lookup = lastRequest;
    auto* const create = session.NewRequest();
    ASSERT_TRUE(Send(RequestCreateJob(create, InodeOf(directory), "new", fuse_file_info {}, RequestCreateJob::Params { .mode = FileMode, .uid = 0, .gid = 0 })));
    ReceiveLookup(lookup, "dir", ServerInode, Attributes(DirectoryMode, 0, 1));
    EXPECT_FALSE(directory.Client().GetAttributes().has_value());

    fuse_reply_err(FUSE_UNTRACK(create), EIO);
}

// The kernel keeps names and attributes on its own: no longer than the client
// may.
TEST_F(MetadataCacheTest, KernelKeepsNamesNoLongerThanTheClient)
{
    tree.SetMetadataLifetime(60s);
    for (const std::uint64_t inode : { ServerInode, std::uint64_t { 0 } }) {
        ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, inode != 0 ? "file" : "missing")));
        if (inode != 0) {
            ReceiveLookup(lastRequest, "file", inode, Attributes(FileMode, 1, 1));
        } else {
            MessageWriter message(FastTransport::Test::CreateBuffers(2));
            message << lastRequest << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::string("missing") << ENOENT;
            Receive(ResponseLookupInJob(ResponseLookupInJob::NotFound::CacheNegative), message);
        }
        session.Replies();
        EXPECT_EQ(session.LastEntry().entry_valid, 60U);
    }
}

// The kernel forgets when it needs memory. The server is not told, so it still
// watches the directory: the client keeps what it knows, and answers from it.
TEST_F(MetadataCacheTest, KernelForgetsAndTheClientKeeps)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.Directory().SetChildrenKnown(true);
    auto& file = directory.AddOrReplaceChild("file", std::filesystem::file_type::regular, DataSize, ServerInode + 1);
    file.AddServerLookup();
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ReceiveBlock(file, 0, false);

    EXPECT_FALSE(KernelForgets({ &file, &directory }));
    EXPECT_TRUE(directory.Directory().ChildrenKnown());
    EXPECT_TRUE(HasBlock(file, 0));

    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "file")));
    EXPECT_EQ(file.GetNlookup(), 1U);
    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "missing")));
}

// Both trees only grew: a Leaf stayed until its name was removed.
TEST_F(MetadataCacheTest, UnusedEntriesAreDropped)
{
    const auto start = std::chrono::steady_clock::now();
    tree.SetMetadataLifetime(30min);
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    auto& file = directory.AddOrReplaceChild("file", std::filesystem::file_type::regular, 0, ServerInode + 1);
    file.AddServerLookup();
    auto& used = tree.GetRoot().AddOrReplaceChild("used", std::filesystem::file_type::regular, 0, ServerInode + 2);
    used.AddServerLookup();
    EXPECT_EQ(tree.GetTrackedLeaves(), 3U);
    tree.NoteUsed(used, start + 10min);
    EXPECT_TRUE(tree.DropUnusedLeaves(start + 29min).empty());

    // The kernel holds them: it is asked first, the entries of a directory
    // before the directory itself.
    EXPECT_EQ(tree.DropUnusedLeaves(start + 31min), (std::vector<std::uint64_t> { InodeOf(file), InodeOf(directory) }));
    EXPECT_NE(tree.GetRoot().FindChild("dir"), nullptr);
    EXPECT_FALSE(KernelForgets({ &file, &directory }));

    EXPECT_TRUE(tree.DropUnusedLeaves(start + 31min).empty());
    EXPECT_EQ(tree.GetRoot().FindChild("dir"), nullptr);
    EXPECT_NE(tree.GetRoot().FindChild("used"), nullptr);
    EXPECT_EQ(tree.GetTrackedLeaves(), 1U);
    std::map<std::uint64_t, std::uint64_t> forgets;
    for (const auto& forget : tree.TakeServerForgets(10)) {
        forgets[forget.serverInode] += forget.nlookup;
    }
    EXPECT_EQ(forgets, (std::map<std::uint64_t, std::uint64_t> { { ServerInode, 1 }, { ServerInode + 1, 1 } }));
}

TEST_F(MetadataCacheTest, UseKeepsAnEntry)
{
    tree.SetMetadataLifetime(1h);
    const auto later = std::chrono::steady_clock::now() + 1h;
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    auto& asked = directory.AddOrReplaceChild("asked", std::filesystem::file_type::regular, 0, ServerInode + 1);
    auto& read = directory.AddOrReplaceChild("read", std::filesystem::file_type::regular, 0, ServerInode + 2);
    auto& unused = directory.AddOrReplaceChild("unused", std::filesystem::file_type::regular, 0, ServerInode + 3);
    for (auto* leaf : { &asked, &read, &unused }) {
        leaf->AddServerLookup();
        tree.NoteUsed(*leaf, later - 2h);
    }
    tree.NoteUsed(directory, later - 2h);
    KernelForgets({ &asked, &read, &unused, &directory });

    (void)Send(RequestGetAttrJob(session.NewRequest(), InodeOf(asked), RemoteFileId::Invalid));
    tree.GetCache().NoteDataUsed(read, later - 30min);
    (void)tree.DropUnusedLeaves(later - 1min);
    EXPECT_NE(directory.FindChild("asked"), nullptr);
    EXPECT_NE(directory.FindChild("read"), nullptr);
    EXPECT_EQ(directory.FindChild("unused"), nullptr);
    // A directory stays as long as what is in it.
    EXPECT_NE(tree.GetRoot().FindChild("dir"), nullptr);

    (void)tree.DropUnusedLeaves(later + 2h);
    EXPECT_EQ(tree.GetRoot().FindChild("dir"), nullptr);
}

// The directory's list of names was complete. Without the dropped one it is
// not: the file would be missing.
TEST_F(MetadataCacheTest, DroppedNameIsAskedFromTheServer)
{
    tree.SetMetadataLifetime(1h);
    // Later, not "2 hours ago": the clock starts at 0 when the machine boots.
    const auto now = std::chrono::steady_clock::now() + 2h;
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.Directory().SetChildrenKnown(true);
    auto& file = directory.AddOrReplaceChild("file", std::filesystem::file_type::regular, 0, ServerInode + 1);
    file.AddServerLookup();
    KernelForgets({ &file });
    tree.NoteUsed(file, now - 2h);
    (void)tree.DropUnusedLeaves(now);
    ASSERT_EQ(directory.FindChild("file"), nullptr);
    EXPECT_TRUE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "file")));
}

// The server frees its Leaf only when the client forgets it.
TEST_F(MetadataCacheTest, DeletedFileIsForgottenOnTheServer)
{
    const auto& held = AddKnown("held", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));
    tree.GetRoot().RemoveChild("held");
    EXPECT_TRUE(tree.TakeServerForgets(10).empty()) << "the kernel holds it";
    EXPECT_TRUE(KernelForgets({ &held }));

    const auto& forgotten = AddKnown("forgotten", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));
    KernelForgets({ &forgotten });
    tree.GetRoot().RemoveChild("forgotten");
    EXPECT_EQ(tree.TakeServerForgets(10).size(), 1U);
}

// The server lost notifications: whatever the client knows may be stale. It
// asks again, and drops the data of the files that did change only.
TEST_F(MetadataCacheTest, LostNotificationsMakeTheClientAskAgain)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.Directory().SetChildrenKnown(true);
    auto& file = tree.GetRoot().AddOrReplaceChild("file", std::filesystem::file_type::regular, DataSize, ServerInode + 1);
    file.AddServerLookup();
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ReceiveBlock(file, 0, false);
    // On its way when the notification comes: may be older than the change.
    directory.Client().InvalidateAttributes();
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(directory), RemoteFileId::Invalid)));
    const auto late = lastRequest;

    MessageWriter message(FastTransport::Test::CreateBuffers(1));
    message << MessageType::NotifyInvalAll;
    Receive(NotifyInvalAllJob {}, message);

    ReceiveGetAttr(late, directory, Attributes(DirectoryMode, 0, 1));
    EXPECT_FALSE(directory.Client().GetCachedStat(InodeOf(directory)).has_value());
    EXPECT_FALSE(directory.Directory().ChildrenKnown());
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    EXPECT_TRUE(HasBlock(file, 0));
    ReceiveGetAttr(lastRequest, file, Attributes(FileMode, DataSize, 1));
    EXPECT_TRUE(HasBlock(file, 0)) << "the file did not change";
    AskAttributes(file, Attributes(FileMode, DataSize, 2));
    EXPECT_FALSE(HasBlock(file, 0)) << "the file changed";
}

TEST_F(MetadataCacheTest, MissingNamesAreRemembered)
{
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "none")));
    MessageWriter message(FastTransport::Test::CreateBuffers(2));
    message << lastRequest << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::string("none") << ENOENT;
    Receive(ResponseLookupInJob(ResponseLookupInJob::NotFound::CacheNegative), message);
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "none"));
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "unknown"));
    AddKnown("none", std::filesystem::file_type::regular, Attributes(FileMode, 1, 1));
    tree.GetRoot().RemoveChild("none");
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "none")) << "something had the name since";
}

// A file nobody used was dropped between two pages of a listing it was in: at
// the end the client took it for one that does not exist.
TEST_F(MetadataCacheTest, FileDroppedDuringAListingIsNotMissing)
{
    tree.SetMetadataLifetime(1h);
    const auto now = std::chrono::steady_clock::now() + 2h;
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.Directory().NoteListed(0, 5, tree.GetClientSession().NextChange());
    auto& file = directory.AddOrReplaceChild("file", std::filesystem::file_type::regular, 0, ServerInode + 1);
    file.AddServerLookup();
    KernelForgets({ &file });
    tree.NoteUsed(file, now - 2h);
    (void)tree.DropUnusedLeaves(now);
    ASSERT_EQ(directory.FindChild("file"), nullptr);
    directory.Directory().NoteListed(5, 5, tree.GetClientSession().NextChange());
    EXPECT_FALSE(directory.Directory().IsKnownMissing("file"));
}

// A listing read from beginning to end without a change tells all names.
TEST_F(MetadataCacheTest, WholeListingMakesTheNamesKnown)
{
    auto& root = tree.GetRoot();
    const auto now = [&] { return tree.GetClientSession().NextChange(); };
    root.Directory().NoteListed(0, 5, now());
    root.Directory().NoteListed(5, 9, now());
    EXPECT_FALSE(root.Directory().ChildrenKnown());
    root.Directory().NoteListed(9, 9, now());
    EXPECT_TRUE(root.Directory().ChildrenKnown());

    root.Directory().SetChildrenKnown(false);
    root.Directory().NoteListed(5, 9, now());
    root.Directory().NoteListed(9, 9, now());
    EXPECT_FALSE(root.Directory().ChildrenKnown()) << "not from the beginning";

    root.Directory().NoteListed(0, 5, now());
    root.Client().NoteOwnChange({}, true, 0);
    root.Directory().NoteListed(5, 5, now());
    EXPECT_FALSE(root.Directory().ChildrenKnown()) << "changed meanwhile";
}

#endif // __linux__
