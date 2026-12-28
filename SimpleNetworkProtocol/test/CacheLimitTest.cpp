#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <utility>
#include <vector>

#include "CacheTreeJob.hpp"
#include "DiskJob.hpp"
#include "FileCache/EvictCacheJob.hpp"
#include "FileCache/FileCache.hpp"
#include "FileCache/ReadReplyJob.hpp"
#include "FileCache/WriteFileCacheJob.hpp"
#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPacket.hpp"
#include "Leaf.hpp"
#include "NativeFile.hpp"
#include "Packet.hpp"
#include "PieceStatus.hpp"

// The size limit and the lifetime of the client's data cache.

namespace {

using namespace std::chrono_literals;
using FastTransport::FileCache::WriteFileCacheJob;
using FastTransport::FileSystem::CacheIndex;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::NativeFile;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::FileSystem::FileCache::FileCache;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::Packet;
using FastTransport::TaskQueue::EvictCacheJob;

constexpr std::size_t PacketSize = 1300;
constexpr auto BlockSize = static_cast<std::size_t>(Leaf::BlockSize);
constexpr std::size_t PacketsPerBlock = (BlockSize + PacketSize - 1) / PacketSize;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class CacheScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& /*job*/) override { }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& job) override { (void)job->ExecuteDisk(*this, {}); }
    void ScheduleCacheTreeJob(std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>&& job) override { _jobs.push_back(std::move(job)); }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }
    void ScheduleReadReply(std::unique_ptr<FastTransport::FileCache::ReadReplyJob>&& job) override { job->Reply(); }

    void RunAll(FileTree& tree)
    {
        while (!_jobs.empty()) {
            const auto job = std::move(_jobs.front());
            _jobs.pop_front();
            job->ExecuteCachedTree(*this, {}, tree);
        }
    }

private:
    std::deque<std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>> _jobs;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

std::uint64_t InodeOf(const Leaf& leaf)
{
    return reinterpret_cast<std::uint64_t>(&leaf); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

class CacheLimitTest : public testing::Test {
protected:
    CacheLimitTest()
    {
        std::filesystem::remove_all(folder);
        std::filesystem::create_directories(folder);
    }
    void TearDown() override { std::filesystem::remove_all(folder); }

    // Files of one shard, as only those compete with each other.
    Leaf& AddFile(std::size_t blocks)
    {
        while (true) {
            auto& leaf = tree.GetRoot().AddChild("file" + std::to_string(files++), std::filesystem::file_type::regular, blocks * BlockSize);
            if (CacheIndex::ShardForInode(InodeOf(leaf)) == shard || files == 1) {
                shard = CacheIndex::ShardForInode(InodeOf(leaf));
                return leaf;
            }
        }
    }

    // A file that another thread takes care of.
    Leaf& AddFileOfOtherShard(std::size_t blocks)
    {
        while (true) {
            auto& leaf = tree.GetRoot().AddChild("file" + std::to_string(files++), std::filesystem::file_type::regular, blocks * BlockSize);
            if (CacheIndex::ShardForInode(InodeOf(leaf)) != shard) {
                return leaf;
            }
        }
    }

    void PutInMemory(Leaf& leaf, std::size_t block)
    {
        IPacket::List data;
        const std::vector<std::byte> payload(PacketSize, std::byte { 'x' });
        for (std::size_t i = 0; i < PacketsPerBlock; ++i) {
            auto packet = std::make_unique<Packet>(1500);
            packet->SetPayload(payload);
            data.push_back(std::move(packet));
        }
        tree.GetCache().AddData(leaf, static_cast<off_t>(block * BlockSize), BlockSize, std::move(data));
    }

    // Moves the block the cache evicts next from memory to disk.
    std::uint64_t EvictToDisk()
    {
        auto evicted = tree.GetCache().GetFreeData(shard);
        const auto inode = evicted.inode;
        WriteFileCacheJob(evicted.inode, evicted.size, evicted.offset, std::move(evicted.data), std::move(evicted.leaf), evicted.eviction).ExecuteCachedTree(scheduler, {}, tree);
        scheduler.RunAll(tree);
        return inode;
    }
    void PutOnDisk(Leaf& leaf, std::size_t block)
    {
        PutInMemory(leaf, block);
        EXPECT_EQ(EvictToDisk(), InodeOf(leaf));
    }

    static PieceStatus Status(Leaf& leaf, std::size_t block) { return leaf.Blocks().GetStatus(block); }
    // What the cache files really take.
    [[nodiscard]] std::size_t BytesInFolder() const
    {
        std::size_t bytes = 0;
        for (const auto& entry : std::filesystem::directory_iterator(folder)) {
            struct stat attr {};
            EXPECT_EQ(stat(entry.path().c_str(), &attr), 0);
            bytes += static_cast<std::size_t>(attr.st_blocks) * 512;
        }
        return bytes;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::filesystem::path folder = "/tmp/cache_limit_test";
    FileTree tree { "/tmp/cache_limit_root", std::filesystem::path(folder) };
    CacheScheduler scheduler;
    std::size_t shard = 0;
    int files = 0;
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

// It took the first file of a hash map.
TEST_F(CacheLimitTest, LeastRecentlyUsedFileLeavesMemoryFirst)
{
    std::vector<Leaf*> leaves;
    for (int i = 0; i < 8; ++i) {
        leaves.push_back(&AddFile(1));
        PutInMemory(*leaves.back(), 0);
    }
    const std::vector<std::size_t> order { 3, 1, 7, 0, 5, 2, 6, 4 };
    auto now = start;
    for (const auto index : order) {
        tree.GetCache().NoteDataUsed(*leaves[index], now += 1s);
    }
    for (const auto index : order) {
        EXPECT_EQ(EvictToDisk(), InodeOf(*leaves[index])) << index;
    }
}

// Regression: an inode is an address, and all of them went to one of the threads.
TEST_F(CacheLimitTest, FilesAreSpreadOverTheThreads)
{
    constexpr int Files = 400;
    std::array<int, CacheIndex::ShardCount> count {};
    for (int i = 0; i < Files; ++i) {
        const auto& leaf = tree.GetRoot().AddChild("spread" + std::to_string(i), std::filesystem::file_type::regular, 1);
        ++count.at(CacheIndex::ShardForInode(InodeOf(leaf)));
    }
    for (const int files : count) {
        EXPECT_GT(files, Files / static_cast<int>(CacheIndex::ShardCount) / 3);
    }
}

// The memory is full of an old file of another thread: that one goes, not the
// block that has just come.
TEST_F(CacheLimitTest, OldFileOfAnotherThreadLeavesMemoryFirst)
{
    constexpr std::size_t Blocks = (CacheIndex::DefaultMemory / BlockSize) + 1;
    auto& old = AddFile(Blocks);
    for (std::size_t block = 0; block < Blocks; ++block) {
        PutInMemory(old, block);
    }
    tree.GetCache().NoteDataUsed(old, start);
    auto& fresh = AddFileOfOtherShard(1);
    PutInMemory(fresh, 0);
    tree.GetCache().NoteDataUsed(fresh, start + 1s);
    ASSERT_TRUE(tree.GetCache().NeedsEviction());

    EvictCacheJob::Run(scheduler, tree, EvictCacheJob::Store::Memory, CacheIndex::ShardForInode(InodeOf(fresh)));
    scheduler.RunAll(tree);
    EXPECT_FALSE(tree.GetCache().NeedsEviction());
    EXPECT_EQ(Status(fresh, 0), PieceStatus::InCache);
    EXPECT_EQ(Status(old, 0), PieceStatus::OnDisk);
    EXPECT_EQ(Status(old, Blocks - 1), PieceStatus::InCache);
}

// All of the older file is being read: the other one has to go, and the job ends.
TEST_F(CacheLimitTest, FileInUseOfAnotherThreadIsSkipped)
{
    constexpr std::size_t Blocks = (CacheIndex::DefaultMemory / BlockSize) + 1;
    auto& old = AddFile(1);
    PutInMemory(old, 0);
    tree.GetCache().NoteDataUsed(old, start);
    const auto pin = old.Blocks().GetData(0, 1);
    auto& fresh = AddFileOfOtherShard(Blocks);
    for (std::size_t block = 0; block < Blocks; ++block) {
        PutInMemory(fresh, block);
    }
    tree.GetCache().NoteDataUsed(fresh, start + 1s);

    EvictCacheJob::Run(scheduler, tree, EvictCacheJob::Store::Memory, CacheIndex::ShardForInode(InodeOf(fresh)));
    scheduler.RunAll(tree);
    EXPECT_FALSE(tree.GetCache().NeedsEviction());
    EXPECT_EQ(Status(old, 0), PieceStatus::InCache);
    EXPECT_EQ(Status(fresh, 0), PieceStatus::OnDisk);
}

TEST_F(CacheLimitTest, OldFileOfAnotherThreadLeavesTheDiskFirst)
{
    tree.GetCache().SetDiskLimit(2 * BlockSize);
    auto& old = AddFile(2);
    PutOnDisk(old, 0);
    PutOnDisk(old, 1);
    tree.GetCache().NoteDataUsed(old, start);
    auto& fresh = AddFileOfOtherShard(1);
    PutInMemory(fresh, 0);
    tree.GetCache().NoteDataUsed(fresh, start + 1s);
    shard = CacheIndex::ShardForInode(InodeOf(fresh));
    EXPECT_EQ(EvictToDisk(), InodeOf(fresh));
    EXPECT_EQ(Status(fresh, 0), PieceStatus::OnDisk);
    EXPECT_EQ(Status(old, 0), PieceStatus::NotFound);
    EXPECT_EQ(Status(old, 1), PieceStatus::OnDisk);
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), 2 * BlockSize);
}

TEST_F(CacheLimitTest, FileInUseDoesNotStopEviction)
{
    std::vector<Leaf*> leaves;
    for (int i = 0; i < 4; ++i) {
        leaves.push_back(&AddFile(1));
        PutInMemory(*leaves.back(), 0);
        tree.GetCache().NoteDataUsed(*leaves.back(), start + std::chrono::seconds(i));
    }
    // All but one are being read, whichever comes first.
    const auto first = leaves[0]->Blocks().GetData(0, 1);
    const auto second = leaves[1]->Blocks().GetData(0, 1);
    const auto last = leaves[3]->Blocks().GetData(0, 1);
    EXPECT_EQ(EvictToDisk(), InodeOf(*leaves[2]));
    EXPECT_TRUE(tree.GetCache().GetFreeData(shard).data.empty());
}

TEST_F(CacheLimitTest, DiskStaysUnderItsLimit)
{
    tree.GetCache().SetDiskLimit(3 * BlockSize);
    auto& old = AddFile(2);
    auto& used = AddFile(1);
    auto& last = AddFile(4);
    PutOnDisk(old, 0);
    PutOnDisk(old, 1);
    PutOnDisk(used, 0);
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), 3 * BlockSize);
    tree.GetCache().NoteDataUsed(old, start + 1s);
    tree.GetCache().NoteDataUsed(used, start + 2s);
    tree.GetCache().NoteDataUsed(last, start + 3s);

    PutOnDisk(last, 0);
    EXPECT_EQ(Status(old, 0), PieceStatus::NotFound);
    EXPECT_EQ(Status(old, 1), PieceStatus::OnDisk);
    PutOnDisk(last, 1);
    EXPECT_EQ(Status(old, 1), PieceStatus::NotFound);
    EXPECT_EQ(Status(used, 0), PieceStatus::OnDisk);
    PutOnDisk(last, 2);
    PutOnDisk(last, 3);
    EXPECT_EQ(Status(used, 0), PieceStatus::NotFound);
    // A file larger than the cache loses its own first blocks.
    EXPECT_EQ(Status(last, 0), PieceStatus::NotFound);
    EXPECT_EQ(Status(last, 3), PieceStatus::OnDisk);

    EXPECT_EQ(tree.GetCache().GetDiskUsage(), 3 * BlockSize);
    EXPECT_LE(BytesInFolder(), (3 * BlockSize) + (4UL * 4096));
}

// The reply is sent from the file by another thread: a freed block would read
// as zeros.
TEST_F(CacheLimitTest, BlockBeingReadStaysOnDisk)
{
    tree.GetCache().SetDiskLimit(BlockSize);
    auto& leaf = AddFile(3);
    PutOnDisk(leaf, 0);
    auto pin = leaf.Blocks().PinDisk(100, 1000);
    PutOnDisk(leaf, 1);
    EXPECT_EQ(Status(leaf, 0), PieceStatus::OnDisk);
    EXPECT_EQ(Status(leaf, 1), PieceStatus::NotFound);
    std::ifstream file(folder / leaf.Blocks().GetCachePath());
    EXPECT_EQ(file.get(), 'x');

    pin.reset();
    PutOnDisk(leaf, 2);
    EXPECT_EQ(Status(leaf, 0), PieceStatus::NotFound);
    EXPECT_EQ(Status(leaf, 2), PieceStatus::OnDisk);
}

TEST_F(CacheLimitTest, UnusedDataIsDropped)
{
    tree.GetCache().SetDataLifetime(30min);
    auto& unused = AddFile(2);
    auto& used = AddFile(2);
    PutOnDisk(unused, 0);
    const auto unusedFile = folder / unused.Blocks().GetCachePath();
    EXPECT_TRUE(std::filesystem::exists(unusedFile));
    PutOnDisk(used, 0);
    PutInMemory(unused, 1);
    PutInMemory(used, 1);
    tree.GetCache().NoteDataUsed(unused, start);
    tree.GetCache().NoteDataUsed(used, start + 10min);

    EXPECT_TRUE(tree.GetCache().DropUnused(shard, start + 29min).empty());
    EXPECT_EQ(tree.GetCache().DropUnused(shard, start + 31min).size(), PacketsPerBlock);
    EXPECT_EQ(Status(unused, 0), PieceStatus::NotFound);
    EXPECT_EQ(Status(unused, 1), PieceStatus::NotFound);
    EXPECT_FALSE(std::filesystem::exists(unusedFile));
    EXPECT_EQ(Status(used, 0), PieceStatus::OnDisk);
    EXPECT_EQ(Status(used, 1), PieceStatus::InCache);
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), BlockSize);
    EXPECT_EQ(tree.GetCache().GetCachedPackets(), static_cast<int>(PacketsPerBlock));

    // It is cached again when it is used again.
    PutOnDisk(unused, 0);
    EXPECT_EQ(Status(unused, 0), PieceStatus::OnDisk);
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), 2 * BlockSize);
}

// Regression: the shard looked whether the Leaf was alive and then used it by
// its address. The main queue drops Leaves meanwhile (DropUnusedLeaves).
TEST_F(CacheLimitTest, EntryDroppedWhileItsDataIsDropped)
{
    tree.GetCache().SetDataLifetime(30min);
    for (int i = 0; i < 200; ++i) {
        auto& leaf = AddFile(1);
        PutInMemory(leaf, 0);
        const std::string name = leaf.GetName();
        std::atomic<bool> started { false };
        const std::jthread shardThread([&] {
            while (!started) { }
            (void)tree.GetCache().DropUnused(shard, start + 1h);
        });
        started = true;
        tree.GetRoot().RemoveChild(name);
    }
}

// Going to disk is not a use.
TEST_F(CacheLimitTest, EvictionKeepsTheTimeOfTheLastUse)
{
    tree.GetCache().SetDataLifetime(30min);
    auto& leaf = AddFile(1);
    PutInMemory(leaf, 0);
    tree.GetCache().NoteDataUsed(leaf, start - 1h);
    EvictToDisk();
    EXPECT_EQ(Status(leaf, 0), PieceStatus::OnDisk);
    (void)tree.GetCache().DropUnused(shard, start);
    EXPECT_EQ(Status(leaf, 0), PieceStatus::NotFound);
}

TEST_F(CacheLimitTest, DeletedAndChangedFilesFreeTheDisk)
{
    auto& changed = AddFile(1);
    PutOnDisk(changed, 0);
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), BlockSize);
    (void)tree.GetCache().InvalidateData(changed);
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), 0U);
    EXPECT_EQ(BytesInFolder(), 0U);

    auto& deleted = AddFile(1);
    PutOnDisk(deleted, 0);
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), BlockSize);
    const auto path = folder / deleted.Blocks().GetCachePath();
    const std::weak_ptr<NativeFile> open = tree.GetCache().GetFileCache().GetFile(path);
    tree.GetRoot().RemoveChild(deleted.GetName().native());
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), 0U);
    EXPECT_FALSE(std::filesystem::exists(path));
    // Deleted but open it would still take the space.
    EXPECT_TRUE(open.expired());
}

TEST_F(CacheLimitTest, LeftoversAreRemoved)
{
    for (const auto* name : { "leaf-1", "leaf-123", "leaf-22", "leaf-x", "leaf-", "other", "leaf-1.txt" }) {
        std::ofstream(folder / name) << "data";
    }
    std::filesystem::create_directories(folder / "leaf-7");
    FileCache::RemoveLeftovers(folder, { "leaf-22" });
    std::vector<std::string> left;
    for (const auto& entry : std::filesystem::directory_iterator(folder)) {
        left.push_back(entry.path().filename());
    }
    std::ranges::sort(left);
    EXPECT_EQ(left, (std::vector<std::string> { "leaf-", "leaf-1.txt", "leaf-22", "leaf-7", "leaf-x", "other" }));
}

// A Leaf may die on any thread, and closes its cache file.
TEST_F(CacheLimitTest, OpenFilesAreSharedBetweenThreads)
{
    FileCache cache;
    std::vector<std::jthread> threads;
    threads.reserve(4);
    for (int thread = 0; thread < 4; ++thread) {
        threads.emplace_back([&] {
            for (int i = 0; i < 500; ++i) {
                const auto path = folder / ("leaf-" + std::to_string(i % 150));
                EXPECT_NE(cache.GetFile(path), nullptr);
                cache.Remove(path);
            }
        });
    }
}

#endif // __linux__
