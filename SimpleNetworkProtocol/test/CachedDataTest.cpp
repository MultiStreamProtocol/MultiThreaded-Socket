#include <algorithm>
#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <ios>
#include <memory>
#include <span>
#include <string>
#include <sys/types.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "BlockCache.hpp"
#include "FileCache/ApplyWriteToCacheJob.hpp"
#include "FileCache/FuseReadFileJob.hpp"
#include "FileCache/ReadReplyJob.hpp"
#include "FileSystem/FlushTimesJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestSetAttrJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/ResponseWriteInJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "IPendingJob.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "PieceStatus.hpp"
#include "ReadAhead.hpp"
#include "RemoteFileHandle.hpp"
#include "SharedData.hpp"
#include "TestPacketSize.hpp"

using FastTransport::FileCache::FuseReadFileJob;
using FastTransport::FileCache::ReadReplyJob;
using FastTransport::FileSystem::BlockCache;
using FastTransport::FileSystem::CacheIndex;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::FileSystem::ReadAhead;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ApplyWriteToCacheJob;
using FastTransport::TaskQueue::FlushTimesJob;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::TaskQueue::RequestLookupJob;
using FastTransport::TaskQueue::RequestSetAttrJob;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::TaskQueue::ResponseWriteInJob;
using FastTransport::Test::Attributes;
using FastTransport::Test::DataSize;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::ServerInode;

// A truncate the server refused was still expected: when someone else's
// writes later gave the file that very size, the client took it for its own
// truncate and showed zeros instead of their data.
TEST_F(MetadataCacheTest, RefusedTruncateDoesNotTurnLaterDataIntoZeros)
{
    constexpr off_t Size = 4 * Leaf::BlockSize;
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));

    ASSERT_TRUE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), Attributes(FileMode, Size, 1), FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, nullptr)));
    ReceiveGetAttrError(lastRequest, ENOSPC);

    file.Client().InvalidateAttributes();
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    ReceiveGetAttr(lastRequest, file, Attributes(FileMode, Size, 2));

    ASSERT_EQ(file.GetSize(), static_cast<std::uintmax_t>(Size));
    EXPECT_NE(file.Blocks().GetStatus(1), PieceStatus::Zero);
}

// The truncate that did succeed is still recognised.
TEST_F(MetadataCacheTest, OwnTruncateIsReadAsZeros)
{
    constexpr off_t Size = 4 * Leaf::BlockSize;
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));

    ASSERT_TRUE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), Attributes(FileMode, Size, 1), FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, nullptr)));
    ReceiveGetAttr(lastRequest, file, Attributes(FileMode, Size, 2));

    ASSERT_EQ(file.GetSize(), static_cast<std::uintmax_t>(Size));
    EXPECT_EQ(const_cast<Leaf&>(file).Blocks().GetStatus(1), PieceStatus::Zero); // NOLINT(cppcoreguidelines-pro-type-const-cast)
}

namespace {

struct Waiter {
    int reads = 0; // read again from the cache or the server
    int servedNow = 0; // had to take the block at once
    bool hadBlock = false;
    int eofs = 0;
} __attribute__((aligned(16)));

class WaitingRead : public FastTransport::FileSystem::IPendingJob {
public:
    WaitingRead(Waiter& waiter, const Leaf& leaf, std::size_t block)
        : _waiter(waiter)
        , _leaf(leaf)
        , _block(block)
    {
    }

    void Execute() override { _waiter.reads++; }
    void ExecuteNow(FileTree& tree) override
    {
        _waiter.servedNow++;
        _waiter.hadBlock = tree.GetData(InodeOf(_leaf), static_cast<off_t>(_block * static_cast<std::size_t>(Leaf::BlockSize)), 1).HasData();
    }
    void Eof(off_t /*eofOffset*/) override { _waiter.eofs++; }

private:
    Waiter& _waiter; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    const Leaf& _leaf; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::size_t _block;
};

} // namespace

// Someone changed the file while a block was on its way. The server read the
// block before the change, and no second notification follows: caching it
// left the old data in the cache for good.
TEST_F(MetadataCacheTest, BlockFetchedBeforeAChangeIsNotKept)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(1));
    EXPECT_TRUE(tree.GetCache().InvalidateData(file).empty());
    ReceiveBlock(file, 1, false);
    EXPECT_FALSE(HasBlock(file, 1));
    EXPECT_EQ(file.Blocks().GetStatus(1), PieceStatus::NotFound);

    // The next fetch is kept.
    ASSERT_TRUE(file.Blocks().SetInFlight(1));
    ReceiveBlock(file, 1, false);
    EXPECT_TRUE(HasBlock(file, 1));
}

// Reads that waited before the change may have the old data, and must: a file
// that changes all the time would keep them waiting forever. Later ones may
// not.
TEST_F(MetadataCacheTest, OnlyReadsFromBeforeTheChangeGetTheOldBlock)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    Waiter before;
    Waiter after;
    ASSERT_TRUE(file.Blocks().SetInFlight(1));
    file.Blocks().AddPendingJob(1, std::make_unique<WaitingRead>(before, file, 1));
    EXPECT_TRUE(tree.GetCache().InvalidateData(file).empty());
    // One fetch of a block at a time: a second reply could not be told apart.
    EXPECT_FALSE(file.Blocks().SetInFlight(1));
    file.Blocks().AddPendingJob(1, std::make_unique<WaitingRead>(after, file, 1));
    ReceiveBlock(file, 1, false);

    EXPECT_EQ(before.servedNow, 1);
    EXPECT_TRUE(before.hadBlock);
    EXPECT_EQ(after.servedNow, 0);
    EXPECT_EQ(after.reads, 1);
    EXPECT_FALSE(HasBlock(file, 1));
}

// The same for a block that was past the end of the file before the change.
TEST_F(MetadataCacheTest, EofFromBeforeTheChangeIsAskedAgain)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    Waiter before;
    Waiter after;
    ASSERT_TRUE(file.Blocks().SetInFlight(1));
    file.Blocks().AddPendingJob(1, std::make_unique<WaitingRead>(before, file, 1));
    EXPECT_TRUE(tree.GetCache().InvalidateData(file).empty());
    file.Blocks().AddPendingJob(1, std::make_unique<WaitingRead>(after, file, 1));
    ReceiveBlock(file, 1, true);

    EXPECT_EQ(before.eofs, 1);
    EXPECT_EQ(after.eofs, 0);
    EXPECT_EQ(after.reads, 1);
}

// The client's own truncate drops a block on its way too: its old bytes must
// not come back.
TEST_F(MetadataCacheTest, BlockFetchedBeforeAnOwnTruncateIsNotKept)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(2));
    EXPECT_TRUE(tree.GetCache().TruncateData(file, Leaf::BlockSize).empty());
    EXPECT_TRUE(tree.GetCache().TruncateData(file, DataSize).empty());
    ReceiveBlock(file, 2, false);
    EXPECT_FALSE(HasBlock(file, 2));
}

// A change of the same size whose notification was lost: the attributes
// showed the new mtime, but the old data stayed.
TEST_F(MetadataCacheTest, NewMtimeDropsTheData)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    const auto fetch = [&] {
        ASSERT_TRUE(file.Blocks().SetInFlight(0));
        ReceiveBlock(file, 0, false);
        ASSERT_TRUE(HasBlock(file, 0));
    };
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    fetch();
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    EXPECT_TRUE(HasBlock(file, 0)) << "nothing changed";

    AskAttributes(file, Attributes(FileMode, DataSize, 2));
    EXPECT_FALSE(HasBlock(file, 0)) << "getattr";

    fetch();
    file.Client().InvalidateAttributes();
    ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "file")));
    ReceiveLookup(lastRequest, "file", ServerInode, Attributes(FileMode, DataSize, 3));
    EXPECT_FALSE(HasBlock(file, 0)) << "lookup";

    fetch();
    ReceiveReadDirPlus("file", Attributes(FileMode, DataSize, 4));
    EXPECT_FALSE(HasBlock(file, 0)) << "readdirplus";
}

// The client's own changes move the mtime as well: they keep the data.
TEST_F(MetadataCacheTest, OwnChangesOfTheMtimeKeepTheData)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ReceiveBlock(file, 0, false);

    // write
    constexpr std::size_t Length = 100;
    auto* const write = session.NewRequest();
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, 2 * Leaf::BlockSize, FastTransport::Test::MakeWriteData(Length))));
    MessageWriter message(FastTransport::Test::CreateBuffers(2));
    message << std::uint64_t { 1 } << 0 << DataSize << timespec { .tv_sec = 5, .tv_nsec = 7 };
    Receive(ResponseWriteInJob {}, message);
    auto written = Attributes(FileMode, DataSize, 5);
    written.st_mtim.tv_nsec = 7;
    AskAttributes(file, written);
    EXPECT_TRUE(HasBlock(file, 0)) << "write";

    // touch
    ASSERT_TRUE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), Attributes(FileMode, DataSize, 3), FUSE_SET_ATTR_MTIME, RemoteFileId::Invalid, nullptr)));
    ReceiveGetAttr(lastRequest, file, Attributes(FileMode, DataSize, 3));
    AskAttributes(file, Attributes(FileMode, DataSize, 3));
    EXPECT_TRUE(HasBlock(file, 0)) << "touch";

    // the times of the writeback cache
    const timespec mtime { .tv_sec = 9, .tv_nsec = 1 };
    file.Client().SetTimesLocally(nullptr, &mtime, mtime);
    ASSERT_TRUE(Send(FlushTimesJob(tree)));
    auto flushed = Attributes(FileMode, DataSize, 9);
    flushed.st_mtim.tv_nsec = 1;
    AskAttributes(file, flushed);
    EXPECT_TRUE(HasBlock(file, 0)) << "flushed times";
}

// A getattr reply that was on its way when a write ended has the mtime of
// before the write: it says nothing about someone else's change.
TEST_F(MetadataCacheTest, OldMtimeAfterAnOwnWriteKeepsTheData)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ReceiveBlock(file, 0, false);

    file.Client().InvalidateAttributes();
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    const auto getattr = lastRequest;
    constexpr std::size_t Length = 100;
    auto* const write = session.NewRequest();
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, DataSize, FastTransport::Test::MakeWriteData(Length))));
    MessageWriter message(FastTransport::Test::CreateBuffers(2));
    message << std::uint64_t { 1 } << 0 << static_cast<off_t>(DataSize + Length) << timespec { .tv_sec = 5, .tv_nsec = 0 };
    Receive(ResponseWriteInJob {}, message);
    ReceiveGetAttr(getattr, file, Attributes(FileMode, DataSize, 1));

    EXPECT_TRUE(HasBlock(file, 0));
    EXPECT_EQ(file.GetSize(), static_cast<std::uintmax_t>(DataSize + Length));
}

// The file shrank on the server and the client does not know yet: the block it
// fetches ends before the read does. The read ran again and again, for ever.
TEST_F(MetadataCacheTest, ReadOfAShrunkFileEnds)
{
    const std::size_t Packet = FastTransport::Test::PayloadSize();
    const auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, static_cast<off_t>(10 * Packet), 1));
    const int before = session.Replies();
    // One read runs past the new end, the other starts there.
    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 10 * Packet, 0, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    ReceivePackets(leaf, 0, 4);
    EXPECT_EQ(session.Replies(), before + 1);
    EXPECT_EQ(session.LastReplySize(), 4 * Packet);

    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 2 * Packet, static_cast<off_t>(6 * Packet), RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    scheduler.RunCacheTreeJobs(tree);
    ReceivePackets(leaf, 0, 4);
    EXPECT_EQ(session.Replies(), before + 2);
    EXPECT_EQ(session.LastReplySize(), 0U);
}

// The cached block is shorter than the file is now: the rest is fetched, and
// not taken for the end of the file.
TEST_F(MetadataCacheTest, ShortCachedBlockIsFetchedAgain)
{
    const std::size_t Packet = FastTransport::Test::PayloadSize();
    const auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, static_cast<off_t>(10 * Packet), 1));
    ReceivePackets(leaf, 0, 4);
    const int before = session.Replies();
    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 10 * Packet, 0, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(session.Replies(), before);
    ReceivePackets(leaf, 0, 10);
    EXPECT_EQ(session.Replies(), before + 1);
    EXPECT_EQ(session.LastReplySize(), 10 * Packet);
}

namespace {

// Moves the cached block to the cache file, as an eviction does. Its bytes there
// are `fill`.
void MoveToDisk(FileTree& tree, Leaf& leaf, std::size_t index, char fill)
{
    const auto path = tree.GetCache().GetCacheFolder() / leaf.Blocks().GetCachePath();
    std::filesystem::create_directories(path.parent_path());
    std::ofstream(path, std::ios::binary | std::ios::app).flush();
    std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
    file.seekp(static_cast<off_t>(index) * Leaf::BlockSize);
    file << std::string(static_cast<std::size_t>(Leaf::BlockSize), fill) << std::flush;
    ASSERT_TRUE(file.good());

    const auto block = leaf.Blocks().ExtractBlock(index);
    ASSERT_TRUE(leaf.Blocks().BeginStore(index, block.eviction));
    leaf.Blocks().FinishStore(index, block.eviction, true);
    ASSERT_EQ(leaf.Blocks().GetStatus(index), PieceStatus::OnDisk);
}

} // namespace

// The read begins in a block on disk and ends in one in memory that is shorter
// than the file is now. The missing bytes were read from the cache file, past
// the block on disk, and the ones in memory came after them.
TEST_F(MetadataCacheTest, ShortBlockAfterOneOnDiskIsFetchedAgain)
{
    const std::size_t Packet = FastTransport::Test::PayloadSize() * 3 / 4; // two are more than a packet
    auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 3 * Leaf::BlockSize, 1));
    ReceivePackets(leaf, 0, BlockPackets());
    ReceivePackets(leaf, 1, 1); // one packet
    ReceivePackets(leaf, 2, BlockPackets());
    MoveToDisk(tree, leaf, 0, 'a');
    MoveToDisk(tree, leaf, 2, 'c');
    const int before = session.Replies();
    const std::string expected = std::string(Packet, 'a') + std::string(2 * Packet, static_cast<char>(FetchedByte));

    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 3 * Packet, Leaf::BlockSize - static_cast<off_t>(Packet), RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(scheduler.RunDiskJobs(), 0U) << "it would lack a part";
    if (session.Replies() != before) {
        FAIL() << "answered with " << session.LastReplySize() << " bytes, right: " << (session.LastReplyText() == expected);
    }
    ReceivePackets(leaf, 1, BlockPackets());
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(scheduler.RunDiskJobs(), 1U);
    EXPECT_EQ(session.Replies(), before + 1);
    EXPECT_EQ(session.LastReplyText(), expected);
    std::filesystem::remove_all(tree.GetCache().GetCacheFolder());
}

// As above, but the file has shrunk on the server: it does end in that block.
TEST_F(MetadataCacheTest, ReadFromDiskEndsWhereTheServersFileDoes)
{
    const std::size_t Part = FastTransport::Test::PayloadSize() * 3 / 4; // two are more than a packet
    const std::size_t Packet = FastTransport::Test::PayloadSize();
    auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 3 * Leaf::BlockSize, 1));
    ReceivePackets(leaf, 0, BlockPackets());
    ReceivePackets(leaf, 1, 1);
    MoveToDisk(tree, leaf, 0, 'a');
    const int before = session.Replies();

    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 3 * Part, Leaf::BlockSize - static_cast<off_t>(Part), RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    scheduler.RunCacheTreeJobs(tree);
    ReceivePackets(leaf, 1, 1);
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(scheduler.RunDiskJobs(), 1U);
    EXPECT_EQ(session.Replies(), before + 1);
    EXPECT_EQ(session.LastReplyText(), std::string(Part, 'a') + std::string(Packet, static_cast<char>(FetchedByte)));
    std::filesystem::remove_all(tree.GetCache().GetCacheFolder());
}

// The client knows what a truncate leaves: its own bytes before the end, and zeros
// after it. It asked the server for them if a write was not answered yet, if
// something was written there since, or if the read went over to a block with data.
TEST_F(MetadataCacheTest, ReadAfterAnOwnTruncateDoesNotWaitForTheServer)
{
    constexpr off_t Size = 4 * Leaf::BlockSize;
    auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));
    std::filesystem::create_directories(tree.GetCache().GetCacheFolder());
    std::string expected;
    const auto truncate = [&](off_t size) {
        EXPECT_TRUE(tree.GetCache().TruncateData(leaf, static_cast<std::uintmax_t>(size)).empty());
        expected.resize(static_cast<std::size_t>(size));
    };
    const auto write = [&](off_t offset, const std::string& data) {
        FastTransport::Protocol::PayloadParts parts;
        parts.Add(std::as_bytes(std::span(data)));
        EXPECT_TRUE(tree.GetCache().ApplyWriteToCache(leaf, offset, parts).freePackets.empty());
        expected.resize(std::max(expected.size(), static_cast<std::size_t>(offset) + data.size()));
        expected.replace(static_cast<std::size_t>(offset), data.size(), data);
    };
    const auto read = [&](off_t offset, std::size_t size) {
        const int before = session.Replies();
        FuseReadFileJob(session.NewRequest(), InodeOf(leaf), size, offset, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
        (void)scheduler.RunDiskJobs();
        ASSERT_EQ(session.Replies(), before + 1) << "it waits for the server";
        EXPECT_TRUE(session.LastReplyText() == expected.substr(static_cast<std::size_t>(offset), size));
    };

    write(0, std::string(static_cast<std::size_t>(Leaf::BlockSize) + 5000, 'a')); // not answered
    truncate(1000);
    truncate(Size);
    read(0, 4096);
    read(900, 200);
    read(Leaf::BlockSize, 4096); // had a write too
    write((2 * Leaf::BlockSize) + 3000, "own");
    read(2 * Leaf::BlockSize, 8192);
    read((2 * Leaf::BlockSize) - 100, 200);
    read((3 * Leaf::BlockSize) - 100, 200);
    for (off_t offset = 0; offset < Size; offset += 60000) {
        read(offset, static_cast<std::size_t>(std::min<off_t>(60000, Size - offset)));
    }
    std::filesystem::remove_all(tree.GetCache().GetCacheFolder());
}

// The answer names the file by its address. It was freed when it was deleted
// and forgotten while a block read ahead was on its way.
TEST_F(MetadataCacheTest, DeletedFileLivesUntilItsBlocksArrive)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    const std::weak_ptr<Leaf> alive = file.weak_from_this();
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ASSERT_TRUE(file.Blocks().SetInFlight(1));
    tree.GetRoot().RemoveChild("file");
    KernelForgets({ &file });
    ASSERT_FALSE(alive.expired());
    ReceiveBlock(file, 0, false);
    ASSERT_FALSE(alive.expired());
    ReceiveBlock(file, 1, true);
    EXPECT_TRUE(alive.expired());
}

// The reader waits for the first block, which got lost, and the ones after it come: more were asked for only when the
// reader went on.
TEST_F(MetadataCacheTest, ArrivingBlocksAskForMoreWhileTheReaderWaits)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 1000 * Leaf::BlockSize, 1));
    constexpr std::size_t Waits = ReadAhead::Min;
    for (std::size_t block = 0; block <= Waits; ++block) {
        FuseReadFileJob(session.NewRequest(), InodeOf(file), 4096, static_cast<off_t>(block) * Leaf::BlockSize, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    }
    const auto blocks = ReadAhead::Min;
    EXPECT_EQ(file.Blocks().GetStatus(Waits + blocks + 1), FastTransport::FileSystem::PieceStatus::NotFound);
    for (std::size_t block = 1; block <= blocks / ReadAhead::WidenAfter; ++block) {
        ReceiveBlock(file, block, false);
    }
    EXPECT_EQ(file.Blocks().GetStatus(Waits + (2 * blocks)), FastTransport::FileSystem::PieceStatus::InFlight);
    file.CancelAllPendingJobs();
}

// The fetches of all readers together must leave packets for other replies.
TEST_F(MetadataCacheTest, ReadAheadStopsAtTheLimitOfFetches)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 1000 * Leaf::BlockSize, 1));
    const auto read = [&](std::size_t block) {
        FuseReadFileJob(session.NewRequest(), InodeOf(file), 4096, static_cast<off_t>(block) * Leaf::BlockSize, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    };
    read(0);
    EXPECT_EQ(tree.GetCache().GetFetches(), 1 + static_cast<int>(ReadAhead::Min));
    for (std::size_t block = 1; block < 190; ++block) {
        read(block);
    }
    EXPECT_EQ(tree.GetCache().GetFetches(), CacheIndex::MaxFetches);

    ReceiveBlock(file, 0, false);
    EXPECT_EQ(tree.GetCache().GetFetches(), CacheIndex::MaxFetches - 1) << "an answered fetch makes room";
    file.CancelAllPendingJobs();
}

namespace {

// What a RequestReadFileJob asks for: [begin, end) in the file.
std::pair<off_t, off_t> ReadRequestedRange(FastTransport::Protocol::IPacket::List&& message)
{
    MessageReader reader(std::move(message));
    MessageType type {};
    const fuse_req* request = nullptr;
    fuse_ino_t inode = 0;
    std::size_t size = 0;
    off_t offset = 0;
    off_t skipped = 0;
    reader >> type >> request >> inode >> size >> offset >> skipped;
    return { offset + skipped, offset + static_cast<off_t>(size) };
}

} // namespace

// The client has the bytes it wrote: the server sends only what is between the
// first and the last gap, the rest would be thrown away.
TEST_F(MetadataCacheTest, OnlyTheMissingPartOfABlockIsRequested)
{
    constexpr off_t Block = Leaf::BlockSize;
    constexpr off_t FirstGap = Block + 60000;
    constexpr off_t LastGapEnd = Block + 90000;
    constexpr std::size_t Read = 4096;
    auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 3 * Block, 1));
    std::filesystem::create_directories(tree.GetCache().GetCacheFolder());
    const auto write = [&](off_t begin, off_t end) {
        const auto data = FastTransport::Test::MakeSharedData(std::vector<std::byte>(static_cast<std::size_t>(end - begin), std::byte { 'w' }));
        ApplyWriteToCacheJob(leaf.shared_from_this(), InodeOf(leaf), begin, data, nullptr).ExecuteCachedTree(scheduler, {}, tree);
    };
    write(Block, FirstGap);
    write(FirstGap + 10000, LastGapEnd - 10000);
    write(LastGapEnd, 2 * Block);
    ASSERT_TRUE(leaf.Blocks().IsOnDisk(Block, static_cast<std::size_t>(FirstGap - Block)));
    (void)scheduler.TakeRequests();

    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), Read, FirstGap, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    const auto requests = scheduler.TakeRequests();
    ASSERT_EQ(requests.size(), 1U) << "both gaps with one";
    ASSERT_TRUE(Send(std::move(*requests.front())));
    EXPECT_EQ(ReadRequestedRange(std::exchange(sent, {})), std::pair(FirstGap, LastGapEnd));
    std::filesystem::remove_all(tree.GetCache().GetCacheFolder());
}

// Regression guard: a read of 4 KB anywhere fetched a block of 128 KB.
TEST_F(MetadataCacheTest, OnlyReadsInOrderFetchWholeBlocks)
{
    constexpr off_t Block = Leaf::BlockSize;
    constexpr off_t Read = 4096;
    auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100 * Block, 1));
    const auto requested = [&](off_t offset, off_t size) {
        FuseReadFileJob(session.NewRequest(), InodeOf(leaf), static_cast<std::size_t>(size), offset, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
        std::vector<std::pair<off_t, off_t>> ranges;
        for (const auto& request : scheduler.TakeRequests()) {
            EXPECT_TRUE(Send(std::move(*request)));
            ranges.push_back(ReadRequestedRange(std::exchange(sent, {})));
        }
        return ranges;
    };
    const std::vector<std::pair<off_t, off_t>> part { { (50 * Block) + Read, (50 * Block) + Read + static_cast<off_t>(BlockCache::PartialReadSize) } };
    EXPECT_EQ(requested((50 * Block) + Read, Read), part);
    const std::vector<std::pair<off_t, off_t>> whole { { 10 * Block, 11 * Block } };
    EXPECT_EQ(requested(10 * Block, 100000), whole) << "a large read";

    const auto inOrder = requested((10 * Block) + 100000, Read);
    ASSERT_EQ(inOrder.size(), ReadAhead::Min) << "the blocks after it";
    EXPECT_EQ(inOrder.front(), std::pair(11 * Block, 12 * Block));
    leaf.CancelAllPendingJobs();
}

// Regression guard: the second block was asked for when the first was there, so the read
// took two round trips.
TEST_F(MetadataCacheTest, ReadAcrossBlocksAsksForAllAtOnce)
{
    constexpr off_t Block = Leaf::BlockSize;
    auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100 * Block, 1));
    using Ranges = std::vector<std::pair<off_t, off_t>>;
    const auto requested = [&](off_t offset, off_t size) {
        FuseReadFileJob(session.NewRequest(), InodeOf(leaf), static_cast<std::size_t>(size), offset, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
        Ranges ranges;
        for (const auto& request : scheduler.TakeRequests()) {
            EXPECT_TRUE(Send(std::move(*request)));
            ranges.push_back(ReadRequestedRange(std::exchange(sent, {})));
        }
        return ranges;
    };
    EXPECT_EQ(requested((50 * Block) - 30000, 60000), (Ranges { { 49 * Block, 50 * Block }, { 50 * Block, 51 * Block } }));
    EXPECT_EQ(requested((20 * Block) + 1, 3 * Block), (Ranges { { 20 * Block, 21 * Block }, { 21 * Block, 22 * Block }, { 22 * Block, 23 * Block }, { 23 * Block, 24 * Block } }));
    EXPECT_EQ(requested((51 * Block) - 100, 60000), (Ranges { { 51 * Block, 52 * Block } })) << "the first is on its way";
    EXPECT_EQ(requested((70 * Block) - 2000, 4096), (Ranges { { (70 * Block) - 2000, (70 * Block) - 2000 + static_cast<off_t>(BlockCache::PartialReadSize) } })) << "one request brings both ends";
    leaf.CancelAllPendingJobs();
}

// One request for each read woke every thread on its way, on both sides.
TEST_F(MetadataCacheTest, BlocksAheadAreAskedForSeveralAtATime)
{
    constexpr std::size_t Blocks = 100;
    auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, Blocks * Leaf::BlockSize, 1));
    std::vector<int> asked(Blocks);
    const auto read = [&](std::size_t block) {
        FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 4096, static_cast<off_t>(block) * Leaf::BlockSize, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
        const auto requests = scheduler.TakeRequests();
        for (const auto& request : requests) {
            EXPECT_TRUE(Send(std::move(*request)));
            asked.at(static_cast<std::size_t>(ReadRequestedRange(std::exchange(sent, {})).first / Leaf::BlockSize))++;
        }
        return requests.size();
    };
    EXPECT_EQ(read(0), 1 + ReadAhead::Min);
    for (std::size_t block = 1; block < ReadAhead::Step; ++block) {
        EXPECT_EQ(read(block), 0U) << block;
    }
    EXPECT_EQ(read(ReadAhead::Step), ReadAhead::Step);
    for (std::size_t block = ReadAhead::Step + 1; block < Blocks; ++block) {
        read(block);
    }
    EXPECT_EQ(asked, std::vector<int>(Blocks, 1)) << "each block once, the last ones too";
    leaf.CancelAllPendingJobs();
}

// Regression guard: assigned over, a pin was forgotten and not released. A read from memory
// and a cache file that cannot be opened does that, and the block was never evicted again.
TEST_F(MetadataCacheTest, PinAssignedOverIsReleased)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ReceiveBlock(file, 0, false);
    auto view = file.Blocks().GetData(0, 1);
    EXPECT_EQ(file.Blocks().GetFirstBlockIndex(), SIZE_MAX);
    view = {};
    EXPECT_EQ(file.Blocks().GetFirstBlockIndex(), 0U);
}

// Replies to large reads run on threads of their own, so the file's shard goes on meanwhile.
TEST_F(MetadataCacheTest, LargeReadIsAnsweredOnAnotherThread)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ReceiveBlock(file, 0, false);
    scheduler.HoldReadReplies();
    const auto read = [&](std::size_t size) {
        FuseReadFileJob(session.NewRequest(), InodeOf(file), size, 0, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    };
    read(ReadReplyJob::MinSize - 4096);
    EXPECT_EQ(session.Replies(), 1) << "a small one at once";

    read(ReadReplyJob::MinSize);
    EXPECT_EQ(session.Replies(), 1);
    auto replies = scheduler.TakeReadReplies();
    ASSERT_EQ(replies.size(), 1U);
    EXPECT_EQ(file.Blocks().GetFirstBlockIndex(), SIZE_MAX) << "the block must stay until then";
    replies.front()->Reply();
    EXPECT_EQ(session.Replies(), 2);
    EXPECT_EQ(session.LastError(), 0);
    EXPECT_EQ(session.LastReplySize(), ReadReplyJob::MinSize);
    EXPECT_EQ(session.LastReplyText().find_first_not_of(static_cast<char>(FetchedByte)), std::string::npos);
    EXPECT_EQ(file.Blocks().GetFirstBlockIndex(), 0U) << "it may be evicted, though the job is still there";
    replies.clear();
    EXPECT_EQ(session.Replies(), 2);
}

TEST_F(MetadataCacheTest, ReadReplyThatNeverRunsIsAnError)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ReceiveBlock(file, 0, false);
    scheduler.HoldReadReplies();
    FuseReadFileJob(session.NewRequest(), InodeOf(file), ReadReplyJob::MinSize, 0, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    ASSERT_EQ(scheduler.TakeReadReplies().size(), 1U);
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), -EIO);
    EXPECT_EQ(file.Blocks().GetFirstBlockIndex(), 0U);
}

// The reply that waits has the bytes from before; its packets go back to the pool after it.
TEST_F(MetadataCacheTest, WriteAndTruncateLeaveAWaitingReadReplyAlone)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    std::filesystem::create_directories(tree.GetCache().GetCacheFolder());
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    ReceiveBlock(file, 0, false);
    scheduler.HoldReadReplies();
    const auto read = [&] {
        FuseReadFileJob(session.NewRequest(), InodeOf(file), ReadReplyJob::MinSize, 0, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    };
    read();
    const auto waiting = scheduler.TakeReadReplies();
    ASSERT_EQ(waiting.size(), 1U);

    const auto data = FastTransport::Test::MakeSharedData(std::vector<std::byte>(ReadReplyJob::MinSize, std::byte { 'w' }));
    ApplyWriteToCacheJob(file.shared_from_this(), InodeOf(file), 0, data, nullptr).ExecuteCachedTree(scheduler, {}, tree);
    EXPECT_TRUE(file.Blocks().Truncate(ReadReplyJob::MinSize / 2).empty());
    EXPECT_TRUE(file.Blocks().TakeReleasedRetiredPackets().empty()) << "the reply needs them";

    waiting.front()->Reply();
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastReplySize(), ReadReplyJob::MinSize);
    EXPECT_EQ(session.LastReplyText().find_first_not_of(static_cast<char>(FetchedByte)), std::string::npos);
    EXPECT_EQ(file.Blocks().TakeReleasedRetiredPackets().size(), BlockPackets());
    std::filesystem::remove_all(tree.GetCache().GetCacheFolder());
}

#endif // __linux__
