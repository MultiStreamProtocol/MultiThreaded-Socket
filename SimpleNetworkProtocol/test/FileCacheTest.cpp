#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <ios>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <sys/types.h>
#include <thread>

#include "FileTree.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Packet.hpp"
#include "PayloadParts.hpp"
#include "PieceStatus.hpp"

namespace {

FastTransport::Protocol::IPacket::List MakePackets(size_t count, char value)
{
    FastTransport::Protocol::IPacket::List data;
    std::array<std::byte, 1400> buffer {};
    for (auto& byte : buffer) {
        byte = std::byte(value);
    }
    for (size_t i = 0; i < count; i++) {
        auto packet = std::make_unique<FastTransport::Protocol::Packet>(1500);
        packet->SetPayload(buffer);
        data.push_back(std::move(packet));
    }
    return data;
}

// Bytes GetData returns for [offset, offset + size), concatenated.
std::string ReadCached(FastTransport::FileSystem::Leaf& leaf, off_t offset, size_t size)
{
    std::string result;
    const auto view = leaf.Blocks().GetData(offset, size);
    for (const auto& span : view.spans) {
        result.append(reinterpret_cast<const char*>(span.data), span.size); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }
    return result;
}

} // namespace

namespace FastTransport::FileSystem {

// ---------------------------------------------------------------------------
// BlockCache::GetFirstBlockIndex tests
// ---------------------------------------------------------------------------

TEST(LeafCacheTest, GetFirstBlockIndexEmptyLeaf)
{
    Leaf root("test", std::filesystem::file_type::regular, 1400, nullptr);
    EXPECT_EQ(root.Blocks().GetFirstBlockIndex(), SIZE_MAX);
}

TEST(LeafCacheTest, GetFirstBlockIndexSingleBlock)
{
    Leaf root("test", std::filesystem::file_type::regular, 1400, nullptr);
    auto data = MakePackets(1, 0);
    root.Blocks().AddData(0, 1400, std::move(data));
    EXPECT_EQ(root.Blocks().GetFirstBlockIndex(), 0);
}

TEST(LeafCacheTest, GetFirstBlockIndexReturnsMinimum)
{
    // Add block 2 first, then block 0 — should always return 0 (minimum)
    Leaf root("test", std::filesystem::file_type::regular, 3 * Leaf::BlockSize, nullptr);

    auto data2 = MakePackets(1, 0);
    root.Blocks().AddData(2 * Leaf::BlockSize, 1400, std::move(data2));

    auto data0 = MakePackets(1, 0);
    root.Blocks().AddData(0, 1400, std::move(data0));

    EXPECT_EQ(root.Blocks().GetFirstBlockIndex(), 0);
}

// ---------------------------------------------------------------------------
// FileTree cache eviction tests
// ---------------------------------------------------------------------------

TEST(FileTreeCacheTest, NeedsEvictionFalseInitially)
{
    const FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    EXPECT_FALSE(tree.GetCache().NeedsEviction());
}

TEST(FileTreeCacheTest, NeedsEvictionFalseUnderLimit)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 100LL * 1024 * 1024);

    // 90 packets are far less than CacheIndex::DefaultMemory.
    auto data = MakePackets(90, 0);
    tree.GetCache().AddData(file, 0, 90 * 1400UL, std::move(data));

    EXPECT_FALSE(tree.GetCache().NeedsEviction());
}

TEST(FileTreeCacheTest, NeedsEvictionTrueOverLimit)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 200LL * Leaf::BlockSize);

    // 120 blocks × 90 packets of 1400 bytes are more than CacheIndex::DefaultMemory.
    constexpr size_t PacketsPerBlock = 90;
    constexpr size_t BlockDataSize = PacketsPerBlock * 1400;
    for (int block = 0; block < 120; block++) {
        auto data = MakePackets(PacketsPerBlock, 0);
        tree.GetCache().AddData(file, static_cast<off_t>(block) * Leaf::BlockSize, BlockDataSize, std::move(data));
    }

    EXPECT_TRUE(tree.GetCache().NeedsEviction());
}

TEST(FileTreeCacheTest, GetFreeDataEmptyWhenNoCachedData)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    for (size_t shard = 0; shard < CacheIndex::ShardCount; ++shard) {
        const auto freeData = tree.GetCache().GetFreeData(shard);
        EXPECT_EQ(freeData.data.size(), 0);
    }
}

TEST(FileTreeCacheTest, GetFreeDataDecrementsUntilUnderLimit)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 200LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    constexpr size_t PacketsPerBlock = 90;
    constexpr size_t BlockDataSize = PacketsPerBlock * 1400;
    for (int block = 0; block < 120; block++) {
        auto data = MakePackets(PacketsPerBlock, 0);
        tree.GetCache().AddData(file, static_cast<off_t>(block) * Leaf::BlockSize, BlockDataSize, std::move(data));
    }
    ASSERT_TRUE(tree.GetCache().NeedsEviction());

    while (tree.GetCache().NeedsEviction()) {
        const auto freeData = tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode));
        if (freeData.data.empty()) {
            break;
        }
    }

    EXPECT_FALSE(tree.GetCache().NeedsEviction());
}

// Dropping a file's cache (the server reported a change, or the client wrote
// or truncated it) must hand the packets back for the receive pool and take
// them out of the eviction counts. It used to just clear the cache: the
// packets were deleted, so every write shrank the client's receive pool until
// it ran dry and the connection stopped (xfstests generic/013 hung).
TEST(FileTreeCacheTest, InvalidateDataReturnsPacketsAndUncounts)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 200LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    constexpr size_t PacketsPerBlock = 90;
    constexpr size_t Blocks = 120;
    for (size_t block = 0; block < Blocks; block++) {
        auto data = MakePackets(PacketsPerBlock, 0);
        tree.GetCache().AddData(file, static_cast<off_t>(block) * Leaf::BlockSize, PacketsPerBlock * 1400, std::move(data));
    }
    ASSERT_TRUE(tree.GetCache().NeedsEviction());

    const auto freePackets = tree.GetCache().InvalidateData(file);

    EXPECT_EQ(freePackets.size(), PacketsPerBlock * Blocks);
    EXPECT_FALSE(tree.GetCache().NeedsEviction());
    EXPECT_EQ(file.Blocks().GetFirstBlockIndex(), SIZE_MAX);
    EXPECT_EQ(tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode)).data.size(), 0);
}

// A file deleted while its data is cached: eviction used to take the Leaf from
// its address (the inode) after the Leaf was freed (use-after-free, the client
// crashed in xfstests generic/013), and the cached packets were deleted
// instead of going back to the receive pool.
TEST(FileTreeCacheTest, DeletedLeafPacketsComeBackWithoutTouchingIt)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 1));

    tree.GetRoot().RemoveChild("file"); // last owner: the Leaf is destroyed

    const auto freeData = tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode));
    EXPECT_EQ(freeData.data.size(), 10);
    EXPECT_EQ(freeData.size, 0);
    EXPECT_EQ(freeData.leaf, nullptr);

    EXPECT_EQ(tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode)).data.size(), 0);
    EXPECT_FALSE(tree.GetCache().NeedsEviction());
}

TEST(FileTreeCacheTest, ResizeDataReturnsPacketsAndSetsSize)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 1));

    const auto freePackets = tree.GetCache().ResizeData(file, 5);

    EXPECT_EQ(freePackets.size(), 10);
    EXPECT_EQ(file.GetSize(), 5);
    EXPECT_EQ(tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode)).data.size(), 0);
}

namespace {

    // The bytes the cache holds at [offset, offset + size), or "" if it does not
    // hold all of them.
    std::string CachedBytes(const FileTree& tree, std::uint64_t inode, off_t offset, std::size_t size)
    {
        std::string bytes;
        const auto view = tree.GetData(inode, offset, size);
        for (const auto& span : view.spans) {
            bytes.append(reinterpret_cast<const char*>(span.data), span.size); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        }
        return bytes.size() == size ? bytes : std::string();
    }

    // What the cache file has there.
    std::string BytesOnDisk(const FileTree& tree, Leaf& file, off_t offset, std::size_t size)
    {
        std::string bytes(size, '\0');
        std::ifstream stream(tree.GetCache().GetCacheFolder() / file.Blocks().GetCachePath(), std::ios::binary);
        stream.seekg(offset);
        stream.read(bytes.data(), static_cast<std::streamsize>(size));
        return bytes;
    }

    Protocol::PayloadParts Parts(const std::string& text)
    {
        Protocol::PayloadParts parts;
        parts.Add(std::as_bytes(std::span(text)));
        return parts;
    }

} // namespace

// Regression: every write dropped the whole file's cache, so a read after a
// small write fetched blocks from the server again, even the written one.
TEST(FileTreeCacheTest, WriteKeepsTheRestOfTheBlock)
{
    std::filesystem::create_directories("/tmp/test_cache_tree/cache");
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 'a'));
    tree.GetCache().AddData(file, 2 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'b'));

    // Across a packet boundary in block 0.
    const std::string written = "written across packets";
    EXPECT_EQ(tree.GetCache().ApplyWriteToCache(file, 1390, Parts(written)).freePackets.size(), 10) << "the block is in the cache file now";
    const std::string expected = std::string(1390, 'a') + written + std::string((10 * 1400) - 1390 - written.size(), 'a');
    EXPECT_TRUE(file.Blocks().IsOnDisk(0, expected.size()));
    EXPECT_EQ(BytesOnDisk(tree, file, 0, expected.size()), expected);

    EXPECT_EQ(tree.GetCache().FinishWrite(file, 1390, written.size(), false, 3LL * Leaf::BlockSize).size(), 0);
    EXPECT_TRUE(file.Blocks().IsOnDisk(0, expected.size()));
    EXPECT_EQ(file.Blocks().GetStatus(2), PieceStatus::InCache);
    EXPECT_EQ(CachedBytes(tree, inode, 2 * Leaf::BlockSize, 5), "bbbbb");
}

TEST(FileTreeCacheTest, WriteDropsABlockItCannotUpdate)
{
    std::filesystem::create_directories("/tmp/test_cache_tree/cache");
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 'a'));
    tree.GetCache().AddData(file, 2 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'b'));

    // Past the cached bytes of block 2: the block goes, block 0 stays.
    const std::string written(100, 'x');
    EXPECT_EQ(tree.GetCache().ApplyWriteToCache(file, (2 * Leaf::BlockSize) + (4L * 1400) - 50, Parts(written)).freePackets.size(), 4);
    EXPECT_EQ(file.Blocks().GetStatus(2), PieceStatus::NotFound);
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::InCache);
    // Block 0 is still counted for eviction.
    EXPECT_EQ(tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode)).data.size(), 10);
}

TEST(FileTreeCacheTest, FailedWriteDropsWhatItCached)
{
    std::filesystem::create_directories("/tmp/test_cache_tree/cache");
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 'a'));
    const std::string written = "lost";
    EXPECT_EQ(tree.GetCache().ApplyWriteToCache(file, 100, Parts(written)).freePackets.size(), 10);

    EXPECT_EQ(tree.GetCache().FinishWrite(file, 100, written.size(), true, 3LL * Leaf::BlockSize).size(), 0);
    EXPECT_FALSE(file.Blocks().IsOnDisk(0, 1));
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::NotFound);
    EXPECT_EQ(file.GetSize(), 3LL * Leaf::BlockSize);
}

// The server copied other bytes into the file.
TEST(FileTreeCacheTest, ReplaceRangeDropsOnlyTheBlocksWithIt)
{
    std::filesystem::create_directories("/tmp/test_cache_tree/cache");
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    for (const off_t block : { 0, 1, 2 }) {
        tree.GetCache().AddData(file, block * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'a'));
    }

    // The last byte is that before block 2.
    EXPECT_EQ(tree.GetCache().ReplaceRange(file, Leaf::BlockSize + 10, Leaf::BlockSize - 10, 4LL * Leaf::BlockSize).size(), 4);
    const auto& status = file.Blocks();
    EXPECT_EQ(status.GetStatus(0), PieceStatus::InCache);
    EXPECT_EQ(status.GetStatus(1), PieceStatus::NotFound);
    EXPECT_EQ(status.GetStatus(2), PieceStatus::InCache);

    EXPECT_EQ(tree.GetCache().ReplaceRange(file, 0, 0, 4LL * Leaf::BlockSize).size(), 0) << "nothing was copied";
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::InCache);
    // A block at a time: what is left is still counted for eviction.
    EXPECT_EQ(tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode)).data.size(), 4);
    EXPECT_EQ(tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode)).data.size(), 4);
}

TEST(FileTreeCacheTest, ResizeDataKeepsTheBlocksBeforeTheNewEnd)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 1));
    tree.GetCache().AddData(file, 2 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 2));

    // Truncate into block 1: blocks 1 and 2 go, block 0 stays.
    auto freePackets = tree.GetCache().ResizeData(file, Leaf::BlockSize + 5);
    EXPECT_EQ(freePackets.size(), 4);
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::InCache);
    EXPECT_EQ(file.GetSize(), Leaf::BlockSize + 5);

    // Extend past the old piece count: the status covers the new blocks.
    freePackets = tree.GetCache().ResizeData(file, 6LL * Leaf::BlockSize);
    EXPECT_EQ(freePackets.size(), 0);
    EXPECT_EQ(file.Blocks().GetStatus(6), PieceStatus::NotFound);
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::InCache);
}

// The client's own truncate: the bytes it cuts off are zero when the file
// grows again, so those blocks need no fetch. generic/014 truncated a file
// 10000 times and fetched 24000 blocks of zeros.
TEST(FileTreeCacheTest, TruncateDataMarksTheCutBlocksZero)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 10LL * Leaf::BlockSize);
    const auto& status = file.Blocks();

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 'a'));
    tree.GetCache().AddData(file, 2 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'b'));
    tree.GetCache().AddData(file, 5 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'c'));

    // Into block 2: its bytes before the end are not all cached, so it is
    // fetched again; the blocks after it are zeros; block 0 stays.
    EXPECT_EQ(tree.GetCache().TruncateData(file, (2 * Leaf::BlockSize) + 5).size(), 8);
    EXPECT_EQ(status.GetStatus(0), PieceStatus::InCache);
    EXPECT_EQ(status.GetStatus(2), PieceStatus::NotFound);
    for (std::size_t index = 3; index <= 9; ++index) {
        EXPECT_EQ(status.GetStatus(index), PieceStatus::Zero) << index;
    }

    // Growing again: everything past the old end is zero as well.
    EXPECT_TRUE(tree.GetCache().TruncateData(file, (12 * Leaf::BlockSize) + 7).empty());
    EXPECT_EQ(file.GetSize(), (12 * Leaf::BlockSize) + 7);
    EXPECT_EQ(status.GetStatus(2), PieceStatus::NotFound);
    for (std::size_t index = 3; index <= 12; ++index) {
        EXPECT_EQ(status.GetStatus(index), PieceStatus::Zero) << index;
    }

    // A size the server reports (Resize) may come from another client's
    // writes: nothing becomes Zero, and the Zero blocks it spans are dropped.
    EXPECT_TRUE(tree.GetCache().ResizeData(file, 4 * Leaf::BlockSize).empty());
    EXPECT_TRUE(tree.GetCache().ResizeData(file, 14 * Leaf::BlockSize).empty());
    EXPECT_EQ(status.GetStatus(3), PieceStatus::Zero);
    for (std::size_t index = 4; index <= 14; ++index) {
        EXPECT_EQ(status.GetStatus(index), PieceStatus::NotFound) << index;
    }
}

// A block being fetched or written may still get data the server had before
// the truncate, or the client's own write: it is dropped, not marked Zero.
TEST(FileTreeCacheTest, TruncateDataDoesNotZeroBlocksInFlightOrBeingWritten)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 10LL * Leaf::BlockSize);
    const auto& status = file.Blocks();

    EXPECT_TRUE(file.Blocks().SetInFlight(5));
    const std::string written(100, 'x');
    EXPECT_TRUE(tree.GetCache().ApplyWriteToCache(file, 6 * Leaf::BlockSize, Parts(written)).freePackets.empty());

    EXPECT_TRUE(tree.GetCache().TruncateData(file, Leaf::BlockSize).empty());
    EXPECT_EQ(status.GetStatus(4), PieceStatus::Zero);
    // Until its reply arrives and is thrown away.
    EXPECT_EQ(status.GetStatus(5), PieceStatus::InFlight);
    EXPECT_TRUE(file.Blocks().FinishFetch(5).stale);
    EXPECT_EQ(status.GetStatus(5), PieceStatus::NotFound);
    EXPECT_EQ(status.GetStatus(6), PieceStatus::NotFound);
    EXPECT_EQ(status.GetStatus(7), PieceStatus::Zero);

    // A write to a Zero block makes it an ordinary block, fetched when read.
    EXPECT_TRUE(tree.GetCache().ApplyWriteToCache(file, 7 * Leaf::BlockSize, Parts(written)).freePackets.empty());
    EXPECT_EQ(status.GetStatus(7), PieceStatus::NotFound);
}

// Regression: the size alone cost memory and time for each block, also when the
// server reported it. Dropping the blocks goes over the known ones only.
TEST(FileTreeCacheTest, HugeFileOfTheServer)
{
    constexpr auto Size = static_cast<std::uintmax_t>(std::numeric_limits<off_t>::max());
    constexpr auto Last = static_cast<std::size_t>(Size / static_cast<std::uintmax_t>(Leaf::BlockSize));
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, Size);
    auto& blocks = file.Blocks();

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 'a'));
    ASSERT_TRUE(blocks.SetInFlight(Last));
    EXPECT_EQ(tree.GetCache().ResizeData(file, 5).size(), 10);
    EXPECT_EQ(blocks.GetStatus(0), PieceStatus::NotFound);
    EXPECT_EQ(blocks.GetStatus(Last), PieceStatus::InFlight) << "until its answer comes";
    EXPECT_TRUE(blocks.FinishFetch(Last).stale);

    EXPECT_TRUE(tree.GetCache().ResizeData(file, Size).empty());
    ASSERT_TRUE(blocks.SetInFlight(Last));
    EXPECT_TRUE(tree.GetCache().InvalidateData(file).empty());
    EXPECT_EQ(blocks.GetStatus(Last), PieceStatus::InFlight);
    EXPECT_TRUE(blocks.FinishFetch(Last).stale);
    EXPECT_EQ(blocks.GetStatus(Last), PieceStatus::NotFound);
}

// A block evicted to the cache file and dropped before the disk write ended
// (a write or truncate changed it) must not come back as OnDisk: the copy on
// disk is stale.
TEST(FileTreeCacheTest, EvictedBlockDroppedMeanwhileDoesNotGoOnDisk)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 'a'));
    auto evicted = file.Blocks().ExtractBlock(0);
    EXPECT_EQ(evicted.data.size(), 10);
    EXPECT_TRUE(file.Blocks().FinishEviction(0, evicted.eviction));

    tree.GetCache().AddData(file, 0, 10 * 1400UL, MakePackets(10, 'a'));
    evicted = file.Blocks().ExtractBlock(0);
    EXPECT_EQ(evicted.data.size(), 10);
    EXPECT_TRUE(tree.GetCache().TruncateData(file, 0).empty());
    EXPECT_FALSE(file.Blocks().FinishEviction(0, evicted.eviction));
}

TEST(FileTreeCacheTest, GetFreeDataSetsStatusNotFound)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 100LL * 1024 * 1024);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    auto data = MakePackets(1, 0);
    tree.GetCache().AddData(file, 0, 1400, std::move(data));

    const auto& blocks = file.Blocks();
    EXPECT_EQ(blocks.GetStatus(0), PieceStatus::InCache);

    tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode));

    EXPECT_EQ(blocks.GetStatus(0), PieceStatus::NotFound);
}

TEST(FileTreeCacheTest, GetFreeDataSetsCorrectSizeForFullBlock)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, static_cast<uintmax_t>(3 * Leaf::BlockSize));
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    // Enough 1400-byte packets to cover the whole block; the last one only partly.
    constexpr size_t Packets = (Leaf::BlockSize + 1399) / 1400;
    auto data = MakePackets(Packets, 0);
    tree.GetCache().AddData(file, 0, static_cast<size_t>(Leaf::BlockSize), std::move(data));

    const auto freeData = tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode));
    ASSERT_GT(freeData.data.size(), 0);
    EXPECT_EQ(freeData.offset, 0);
    EXPECT_EQ(freeData.size, static_cast<size_t>(Leaf::BlockSize));
}

// A block only partly in cache used to be reported with the full block size, so
// WriteFileCacheJob walked past the end of its packets (UB) and marked the whole
// block OnDisk although most of it was never written. Such a block must not be
// written: size 0 tells the caller to only free the packets.
TEST(FileTreeCacheTest, GetFreeDataDoesNotWritePartialBlock)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3ULL * static_cast<uintmax_t>(Leaf::BlockSize));
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    // Half a block.
    auto data = MakePackets(50, 0);
    tree.GetCache().AddData(file, 0, 50ULL * 1400, std::move(data));

    const auto freeData = tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode));
    EXPECT_EQ(freeData.data.size(), 50U);
    EXPECT_EQ(freeData.size, 0U);
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::NotFound);
}

TEST(FileTreeCacheTest, GetFreeDataSetsCorrectSizeForLastBlock)
{
    constexpr size_t LastBlockBytes = 1400;
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular,
        static_cast<uintmax_t>(Leaf::BlockSize) + LastBlockBytes);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    // Add one packet to block 1 (last/partial block)
    auto data = MakePackets(1, 0);
    const off_t lastBlockOffset = Leaf::BlockSize;
    tree.GetCache().AddData(file, lastBlockOffset, LastBlockBytes, std::move(data));

    const auto freeData = tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode));
    ASSERT_GT(freeData.data.size(), 0);
    EXPECT_EQ(freeData.size, LastBlockBytes);
}

TEST(FileTreeCacheTest, GetFreeDataEvictsOldestBlock)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 200LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    // Add data to blocks 0 and 2
    auto data0 = MakePackets(1, 0);
    tree.GetCache().AddData(file, 0, 1400, std::move(data0));

    auto data2 = MakePackets(1, 0);
    tree.GetCache().AddData(file, 2 * Leaf::BlockSize, 1400, std::move(data2));

    // GetFreeData should evict block 0 (smallest index)
    const auto freeData = tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode));
    ASSERT_GT(freeData.data.size(), 0);
    EXPECT_EQ(freeData.offset, 0);

    // Block 0 should now be NotFound, block 2 still InCache
    const auto& blocks = file.Blocks();
    EXPECT_EQ(blocks.GetStatus(0), PieceStatus::NotFound);
    EXPECT_EQ(blocks.GetStatus(2), PieceStatus::InCache);
}

// A pinned range replaced by newer data is retired: it leaves the block but
// its packets stay counted as cached until something gives them back. They
// were given back only by a later AddData on the same Leaf. If the file is not
// read again, eviction finds no block to extract (GetFreeData returns nothing,
// so ApplyBlockCacheJob's eviction loop stops for the whole shard) while the
// packets are still counted and never return to the receive pool. Once the pin
// is released, eviction alone must hand every packet back.
TEST(FileTreeCacheTest, EvictionReturnsRetiredPacketsAfterPinRelease)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 10ULL * 1400);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    const size_t shard = CacheIndex::ShardForInode(inode);

    size_t added = 0;
    size_t returned = 0;

    added += 1;
    returned += tree.GetCache().AddData(file, 0, 700, MakePackets(1, 'a')).size(); // short read at the old EOF
    {
        const auto view = tree.GetData(inode, 0, 700); // pinned, as by a pending reply
        ASSERT_EQ(view.spans.size(), 1U);

        added += 2;
        returned += tree.GetCache().AddData(file, 0, 2UL * 1400, MakePackets(2, 'b')).size(); // the file grew: retires 'a'
    } // pin released; no further AddData on this file

    for (int i = 0; i < 10; ++i) {
        const auto freeData = tree.GetCache().GetFreeData(shard);
        if (freeData.data.empty()) {
            break;
        }
        returned += freeData.data.size();
    }

    EXPECT_EQ(returned, added);
    EXPECT_EQ(file.Blocks().GetFirstBlockIndex(), SIZE_MAX);
}

// Data that lies entirely inside an already cached range adds nothing: its
// packets must come back to the caller. The old trimming instead shrank the
// cached range to `size` (prev + size - overlap), losing cached bytes.
TEST(LeafCacheTest, AddDataAlreadyCachedReturnsPackets)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);

    auto first = MakePackets(3, 'a');
    leaf.Blocks().AddData(0, 3UL * 1400, std::move(first));

    auto again = MakePackets(1, 'z');
    const auto returned = leaf.Blocks().AddData(0, 1400, std::move(again));
    EXPECT_EQ(returned.size(), 1U);
    EXPECT_TRUE(ReadCached(leaf, 0, 3UL * 1400) == std::string(3UL * 1400, 'a'));
    // The range must still cover all of [0, 4200) (eviction relies on its size).
    EXPECT_EQ(leaf.Blocks().ExtractBlock(0).size, 3U * 1400);
}

// The block was in memory already, shorter than the new data: the new data was
// handed back, so the bytes past the old range's end were lost
// while the block stayed InCache. A read there got a short reply mid-file,
// which the kernel takes for EOF. The longer data must replace the old range.
TEST(LeafCacheTest, AddDataLongerAtSameOffsetReplacesRange)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);
    leaf.Blocks().AddData(0, 700, MakePackets(1, 'a')); // [0, 700): e.g. a short read at the old EOF

    const auto returned = leaf.Blocks().AddData(0, 2UL * 1400, MakePackets(2, 'b')); // the file grew

    EXPECT_EQ(returned.size(), 1U); // the old range's packet
    EXPECT_TRUE(ReadCached(leaf, 0, 2UL * 1400) == std::string(2UL * 1400, 'b'));
}

// Same as AddDataLongerAtSameOffsetReplacesRange, but a reply still points into
// the old range. Its packets must not be reused while pinned, so the new data
// used to be handed back and the tail lost. The old range must leave the cache
// with its packets intact, and they must come back once the pin is released.
TEST(LeafCacheTest, AddDataLongerAtSameOffsetReplacesPinnedRange)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 2 * Leaf::BlockSize, nullptr);
    leaf.Blocks().AddData(0, 700, MakePackets(1, 'a'));
    const std::byte* pinnedPayload = nullptr;
    {
        const auto view = leaf.Blocks().GetData(0, 700); // pinned, as by a pending reply
        ASSERT_EQ(view.spans.size(), 1U);
        pinnedPayload = view.spans.front().data;
        EXPECT_EQ(leaf.Blocks().GetFirstBlockIndex(), SIZE_MAX); // not evictable

        const auto returned = leaf.Blocks().AddData(0, 2UL * 1400, MakePackets(2, 'b'));

        EXPECT_TRUE(returned.empty()); // the pinned packet stays out of the pool
        EXPECT_TRUE(ReadCached(leaf, 0, 2UL * 1400) == std::string(2UL * 1400, 'b'));
        EXPECT_EQ(std::string(reinterpret_cast<const char*>(pinnedPayload), 700), std::string(700, 'a')); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }

    // Pin released: the next AddData hands the old packet back.
    auto returned = leaf.Blocks().AddData(Leaf::BlockSize, 1400, MakePackets(1, 'z'));
    ASSERT_EQ(returned.size(), 1U);
    EXPECT_EQ(static_cast<const void*>(returned.front()->GetPayload().data()), static_cast<const void*>(pinnedPayload));
}

// Notifications come for files nobody opened too: they must not cost each of them a
// block cache.
TEST(FileTreeCacheTest, NotificationsMakeNoBlockCache)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 10);
    const auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)

    EXPECT_TRUE(tree.GetCache().ResizeData(file, 100).empty());
    EXPECT_TRUE(tree.GetCache().ReplaceRange(file, 0, 50, 200).empty());
    EXPECT_TRUE(tree.GetCache().DropBlock(file, 0).empty());
    EXPECT_TRUE(tree.GetCache().InvalidateData(file).empty());
    EXPECT_FALSE(tree.GetData(inode, 0, 10).HasData());
    EXPECT_EQ(file.GetSize(), 200U);
    EXPECT_EQ(file.FindBlocks(), nullptr);
}

// What the jobs report about a block moves it only from the status it is about.
TEST(LeafCacheTest, StatusFollowsWhatHappenedToTheBlock)
{
    const auto leaf = std::make_shared<Leaf>("test", std::filesystem::file_type::regular, 3 * Leaf::BlockSize, nullptr);
    auto& blocks = leaf->Blocks();
    EXPECT_EQ(blocks.GetStatus(100), PieceStatus::NotFound); // past the end

    ASSERT_TRUE(blocks.SetInFlight(0));
    blocks.ForgetZeros(0);
    EXPECT_EQ(blocks.GetStatus(0), PieceStatus::InFlight);
    EXPECT_FALSE(blocks.FinishFetch(0).stale);
    EXPECT_EQ(blocks.GetStatus(0), PieceStatus::NotFound);

    // Written to the cache file, or not.
    for (const bool written : { false, true }) {
        blocks.AddData(0, 1400, MakePackets(1, 'a'));
        (void)blocks.FinishFetch(0);
        EXPECT_EQ(blocks.GetStatus(0), PieceStatus::InCache);
        const auto evicted = blocks.ExtractBlock(0);
        ASSERT_TRUE(blocks.BeginStore(0, evicted.eviction));
        blocks.FinishStore(0, evicted.eviction, written);
        EXPECT_EQ(blocks.GetStatus(0), written ? PieceStatus::OnDisk : PieceStatus::NotFound);
    }

    EXPECT_TRUE(blocks.Truncate(Leaf::BlockSize).empty());
    ASSERT_EQ(blocks.GetStatus(1), PieceStatus::Zero);
    blocks.ForgetZeros(1);
    EXPECT_EQ(blocks.GetStatus(1), PieceStatus::NotFound);
}

// The blocks come from the server: data that is not a block from its start is not
// cached, its packets come back, and the block can be asked for again.
TEST(LeafCacheTest, AddDataTakesOnlyBlocks)
{
    const auto leaf = std::make_shared<Leaf>("test", std::filesystem::file_type::regular, 2 * Leaf::BlockSize, nullptr);
    ASSERT_TRUE(leaf->Blocks().SetInFlight(0));
    const auto fetch = leaf->Blocks().FinishFetch(0);

    EXPECT_EQ(leaf->Blocks().AddData(1400, 1400, MakePackets(1, 'a')).size(), 1U);
    EXPECT_EQ(leaf->Blocks().AddData(0, 100UL * 1400, MakePackets(100, 'a')).size(), 100U); // longer than a block
    EXPECT_EQ(leaf->Blocks().AddData(100 * Leaf::BlockSize, 1400, MakePackets(1, 'a')).size(), 1U); // past the end
    EXPECT_EQ(leaf->Blocks().GetFirstBlockIndex(), SIZE_MAX);
    EXPECT_EQ(leaf->Blocks().GetStatus(0), PieceStatus::NotFound);
}

} // namespace FastTransport::FileSystem

// A notification about the root ran on the shard of its inode (1) and changed
// the shard of its address, which belongs to another thread. ThreadSanitizer
// sees it.
TEST(FileCacheTest, InvalidatingTheRootTouchesNoOtherShard)
{
    using FastTransport::FileSystem::CacheIndex;
    using FastTransport::FileSystem::FileTree;
    using FastTransport::FileSystem::Leaf;
    FileTree tree("/tmp/test_root_shard", "/tmp/test_root_shard_cache");
    const auto inodeOf = [](const Leaf& leaf) { return reinterpret_cast<std::uint64_t>(&leaf); }; // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    const auto shard = CacheIndex::ShardForInode(inodeOf(tree.GetRoot()));
    Leaf* sameShard = nullptr;
    for (int number = 0; sameShard == nullptr; ++number) {
        auto& leaf = tree.GetRoot().AddChild(std::to_string(number), std::filesystem::file_type::regular, 0);
        if (CacheIndex::ShardForInode(inodeOf(leaf)) == shard) {
            sameShard = &leaf;
        }
    }
    {
        const std::jthread owner([&] { tree.GetCache().NoteBlockOnDisk(*sameShard, 0); });
        const std::jthread notified([&] { EXPECT_TRUE(tree.GetCache().InvalidateData(tree.GetRoot()).empty()); });
    }
    EXPECT_TRUE(tree.GetCache().InvalidateData(*sameShard).empty());
}
