#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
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
#include "FileCache/FileCache.hpp"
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
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::NativeFile;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::FileSystem::FileCache::FileCache;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::Packet;

constexpr std::size_t PacketSize = 1300;
constexpr auto BlockSize = static_cast<std::size_t>(Leaf::BlockSize);
constexpr std::size_t PacketsPerBlock = BlockSize / PacketSize;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class NullScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& /*job*/) override { }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>&& /*job*/) override { }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }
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
            if (FileTree::ShardForInode(InodeOf(leaf)) == shard || files == 1) {
                shard = FileTree::ShardForInode(InodeOf(leaf));
                return leaf;
            }
        }
    }

    void PutInMemory(const Leaf& leaf, std::size_t block)
    {
        IPacket::List data;
        const std::vector<std::byte> payload(PacketSize, std::byte { 'x' });
        for (std::size_t i = 0; i < PacketsPerBlock; ++i) {
            auto packet = std::make_unique<Packet>(1500);
            packet->SetPayload(payload);
            data.push_back(std::move(packet));
        }
        tree.AddData(InodeOf(leaf), static_cast<off_t>(block * BlockSize), BlockSize, std::move(data));
    }

    // Moves the block the cache evicts next from memory to disk.
    std::uint64_t EvictToDisk()
    {
        auto evicted = tree.GetFreeData(shard);
        const auto inode = evicted.inode;
        WriteFileCacheJob(evicted.inode, evicted.size, evicted.offset, std::move(evicted.data), std::move(evicted.leaf), evicted.eviction).ExecuteCachedTree(scheduler, {}, tree);
        return inode;
    }
    void PutOnDisk(const Leaf& leaf, std::size_t block)
    {
        PutInMemory(leaf, block);
        EXPECT_EQ(EvictToDisk(), InodeOf(leaf));
    }

    static PieceStatus Status(Leaf& leaf, std::size_t block) { return leaf.GetPiecesStatus()->GetStatus(block); }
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
    NullScheduler scheduler;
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
        tree.NoteDataUsed(InodeOf(*leaves[index]), now += 1s);
    }
    for (const auto index : order) {
        EXPECT_EQ(EvictToDisk(), InodeOf(*leaves[index])) << index;
    }
}

TEST_F(CacheLimitTest, FileInUseDoesNotStopEviction)
{
    std::vector<Leaf*> leaves;
    for (int i = 0; i < 4; ++i) {
        leaves.push_back(&AddFile(1));
        PutInMemory(*leaves.back(), 0);
        tree.NoteDataUsed(InodeOf(*leaves.back()), start + std::chrono::seconds(i));
    }
    // All but one are being read, whichever comes first.
    const auto first = leaves[0]->GetData(0, 1);
    const auto second = leaves[1]->GetData(0, 1);
    const auto last = leaves[3]->GetData(0, 1);
    EXPECT_EQ(EvictToDisk(), InodeOf(*leaves[2]));
    EXPECT_TRUE(tree.GetFreeData(shard).data.empty());
}

TEST_F(CacheLimitTest, DiskStaysUnderItsLimit)
{
    tree.SetDiskLimit(3 * BlockSize);
    auto& old = AddFile(2);
    auto& used = AddFile(1);
    auto& last = AddFile(4);
    PutOnDisk(old, 0);
    PutOnDisk(old, 1);
    PutOnDisk(used, 0);
    EXPECT_EQ(tree.GetDiskUsage(), 3 * BlockSize);
    tree.NoteDataUsed(InodeOf(old), start + 1s);
    tree.NoteDataUsed(InodeOf(used), start + 2s);
    tree.NoteDataUsed(InodeOf(last), start + 3s);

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

    EXPECT_EQ(tree.GetDiskUsage(), 3 * BlockSize);
    EXPECT_LE(BytesInFolder(), (3 * BlockSize) + (4UL * 4096));
}

// The reply is sent from the file by another thread: a freed block would read
// as zeros.
TEST_F(CacheLimitTest, BlockBeingReadStaysOnDisk)
{
    tree.SetDiskLimit(BlockSize);
    auto& leaf = AddFile(3);
    PutOnDisk(leaf, 0);
    auto pin = leaf.PinDisk(100, 1000);
    PutOnDisk(leaf, 1);
    EXPECT_EQ(Status(leaf, 0), PieceStatus::OnDisk);
    EXPECT_EQ(Status(leaf, 1), PieceStatus::NotFound);
    std::ifstream file(folder / leaf.GetCachePath());
    EXPECT_EQ(file.get(), 'x');

    pin.reset();
    PutOnDisk(leaf, 2);
    EXPECT_EQ(Status(leaf, 0), PieceStatus::NotFound);
    EXPECT_EQ(Status(leaf, 2), PieceStatus::OnDisk);
}

TEST_F(CacheLimitTest, UnusedDataIsDropped)
{
    tree.SetDataLifetime(30min);
    auto& unused = AddFile(2);
    auto& used = AddFile(2);
    PutOnDisk(unused, 0);
    PutOnDisk(used, 0);
    PutInMemory(unused, 1);
    PutInMemory(used, 1);
    tree.NoteDataUsed(InodeOf(unused), start);
    tree.NoteDataUsed(InodeOf(used), start + 10min);

    EXPECT_TRUE(tree.DropUnused(shard, start + 29min).empty());
    EXPECT_EQ(tree.DropUnused(shard, start + 31min).size(), PacketsPerBlock);
    EXPECT_EQ(Status(unused, 0), PieceStatus::NotFound);
    EXPECT_EQ(Status(unused, 1), PieceStatus::NotFound);
    EXPECT_FALSE(std::filesystem::exists(folder / unused.GetCachePath()));
    EXPECT_EQ(Status(used, 0), PieceStatus::OnDisk);
    EXPECT_EQ(Status(used, 1), PieceStatus::InCache);
    EXPECT_EQ(tree.GetDiskUsage(), BlockSize);
    EXPECT_EQ(tree.GetCachedPackets(), static_cast<int>(PacketsPerBlock));

    // It is cached again when it is used again.
    PutOnDisk(unused, 0);
    EXPECT_EQ(Status(unused, 0), PieceStatus::OnDisk);
    EXPECT_EQ(tree.GetDiskUsage(), 2 * BlockSize);
}

// Regression: the shard looked whether the Leaf was alive and then used it by
// its address. The main queue drops Leaves meanwhile (DropUnusedLeaves).
TEST_F(CacheLimitTest, EntryDroppedWhileItsDataIsDropped)
{
    tree.SetDataLifetime(30min);
    for (int i = 0; i < 200; ++i) {
        const auto& leaf = AddFile(1);
        PutInMemory(leaf, 0);
        const std::string name = leaf.GetName();
        std::atomic<bool> started { false };
        const std::jthread shardThread([&] {
            while (!started) { }
            (void)tree.DropUnused(shard, start + 1h);
        });
        started = true;
        tree.GetRoot().RemoveChild(name);
    }
}

// Going to disk is not a use.
TEST_F(CacheLimitTest, EvictionKeepsTheTimeOfTheLastUse)
{
    tree.SetDataLifetime(30min);
    auto& leaf = AddFile(1);
    PutInMemory(leaf, 0);
    tree.NoteDataUsed(InodeOf(leaf), start - 1h);
    EvictToDisk();
    EXPECT_EQ(Status(leaf, 0), PieceStatus::OnDisk);
    (void)tree.DropUnused(shard, start);
    EXPECT_EQ(Status(leaf, 0), PieceStatus::NotFound);
}

TEST_F(CacheLimitTest, DeletedAndChangedFilesFreeTheDisk)
{
    auto& changed = AddFile(1);
    PutOnDisk(changed, 0);
    EXPECT_EQ(tree.GetDiskUsage(), BlockSize);
    (void)tree.InvalidateData(InodeOf(changed));
    EXPECT_EQ(tree.GetDiskUsage(), 0U);
    EXPECT_EQ(BytesInFolder(), 0U);

    auto& deleted = AddFile(1);
    PutOnDisk(deleted, 0);
    EXPECT_EQ(tree.GetDiskUsage(), BlockSize);
    const auto path = folder / deleted.GetCachePath();
    const std::weak_ptr<NativeFile> open = tree.GetFileCache().GetFile(path);
    tree.GetRoot().RemoveChild(deleted.GetName().native());
    EXPECT_EQ(tree.GetDiskUsage(), 0U);
    EXPECT_FALSE(std::filesystem::exists(path));
    // Deleted but open it would still take the space.
    EXPECT_TRUE(open.expired());
}

TEST_F(CacheLimitTest, LeftoversAreRemoved)
{
    for (const auto* name : { "leaf-1", "leaf-123", "leaf-x", "leaf-", "other", "leaf-1.txt" }) {
        std::ofstream(folder / name) << "data";
    }
    std::filesystem::create_directories(folder / "leaf-7");
    FileCache::RemoveLeftovers(folder);
    std::vector<std::string> left;
    for (const auto& entry : std::filesystem::directory_iterator(folder)) {
        left.push_back(entry.path().filename());
    }
    std::ranges::sort(left);
    EXPECT_EQ(left, (std::vector<std::string> { "leaf-", "leaf-1.txt", "leaf-7", "leaf-x", "other" }));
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
