#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <ios>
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
std::string ReadCached(const FastTransport::FileSystem::Leaf& leaf, off_t offset, size_t size)
{
    std::string result;
    const auto view = leaf.GetData(offset, size);
    for (const auto& span : view.spans) {
        result.append(reinterpret_cast<const char*>(span.data), span.size); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }
    return result;
}

} // namespace

namespace FastTransport::FileSystem {

// ---------------------------------------------------------------------------
// Leaf::GetFirstBlockIndex tests
// ---------------------------------------------------------------------------

TEST(LeafCacheTest, GetFirstBlockIndexEmptyLeaf)
{
    const Leaf root("test", std::filesystem::file_type::regular, 1400, nullptr);
    EXPECT_EQ(root.GetFirstBlockIndex(), SIZE_MAX);
}

TEST(LeafCacheTest, GetFirstBlockIndexSingleBlock)
{
    Leaf root("test", std::filesystem::file_type::regular, 1400, nullptr);
    auto data = MakePackets(1, 0);
    root.AddData(0, 1400, std::move(data));
    EXPECT_EQ(root.GetFirstBlockIndex(), 0);
}

TEST(LeafCacheTest, GetFirstBlockIndexReturnsMinimum)
{
    // Add block 2 first, then block 0 — should always return 0 (minimum)
    Leaf root("test", std::filesystem::file_type::regular, 3 * Leaf::BlockSize, nullptr);

    auto data2 = MakePackets(1, 0);
    root.AddData(2 * Leaf::BlockSize, 1400, std::move(data2));

    auto data0 = MakePackets(1, 0);
    root.AddData(0, 1400, std::move(data0));

    EXPECT_EQ(root.GetFirstBlockIndex(), 0);
}

// ---------------------------------------------------------------------------
// FileTree cache eviction tests
// ---------------------------------------------------------------------------

TEST(FileTreeCacheTest, NeedsEvictionFalseInitially)
{
    const FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    EXPECT_FALSE(tree.NeedsEviction());
}

TEST(FileTreeCacheTest, NeedsEvictionFalseUnderLimit)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 100LL * 1024 * 1024);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    // 100 packets << MaxCachePackets (10000)
    auto data = MakePackets(100, 0);
    tree.AddData(inode, 0, 100 * 1400UL, std::move(data));

    EXPECT_FALSE(tree.NeedsEviction());
}

TEST(FileTreeCacheTest, NeedsEvictionTrueOverLimit)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 20LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    // 12 blocks × 900 packets = 10800 > MaxCachePackets (10000)
    constexpr size_t PacketsPerBlock = 900;
    constexpr size_t BlockDataSize = PacketsPerBlock * 1400;
    for (int block = 0; block < 12; block++) {
        auto data = MakePackets(PacketsPerBlock, 0);
        tree.AddData(inode, static_cast<off_t>(block) * Leaf::BlockSize, BlockDataSize, std::move(data));
    }

    EXPECT_TRUE(tree.NeedsEviction());
}

TEST(FileTreeCacheTest, GetFreeDataEmptyWhenNoCachedData)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    for (size_t shard = 0; shard < FileTree::ShardCount; ++shard) {
        const auto freeData = tree.GetFreeData(shard);
        EXPECT_EQ(freeData.data.size(), 0);
    }
}

TEST(FileTreeCacheTest, GetFreeDataDecrementsUntilUnderLimit)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 20LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    constexpr size_t PacketsPerBlock = 900;
    constexpr size_t BlockDataSize = PacketsPerBlock * 1400;
    for (int block = 0; block < 12; block++) {
        auto data = MakePackets(PacketsPerBlock, 0);
        tree.AddData(inode, static_cast<off_t>(block) * Leaf::BlockSize, BlockDataSize, std::move(data));
    }
    ASSERT_TRUE(tree.NeedsEviction());

    while (tree.NeedsEviction()) {
        const auto freeData = tree.GetFreeData(FileTree::ShardForInode(inode));
        if (freeData.data.empty()) {
            break;
        }
    }

    EXPECT_FALSE(tree.NeedsEviction());
}

// Dropping a file's cache (the server reported a change, or the client wrote
// or truncated it) must hand the packets back for the receive pool and take
// them out of the eviction counts. It used to just clear the cache: the
// packets were deleted, so every write shrank the client's receive pool until
// it ran dry and the connection stopped (xfstests generic/013 hung).
TEST(FileTreeCacheTest, InvalidateDataReturnsPacketsAndUncounts)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 20LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    constexpr size_t PacketsPerBlock = 900;
    constexpr size_t Blocks = 12;
    for (size_t block = 0; block < Blocks; block++) {
        auto data = MakePackets(PacketsPerBlock, 0);
        tree.AddData(inode, static_cast<off_t>(block) * Leaf::BlockSize, PacketsPerBlock * 1400, std::move(data));
    }
    ASSERT_TRUE(tree.NeedsEviction());

    const auto freePackets = tree.InvalidateData(inode);

    EXPECT_EQ(freePackets.size(), PacketsPerBlock * Blocks);
    EXPECT_FALSE(tree.NeedsEviction());
    EXPECT_EQ(file.GetFirstBlockIndex(), SIZE_MAX);
    EXPECT_EQ(tree.GetFreeData(FileTree::ShardForInode(inode)).data.size(), 0);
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
    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 1));

    tree.GetRoot().RemoveChild("file"); // last owner: the Leaf is destroyed

    const auto freeData = tree.GetFreeData(FileTree::ShardForInode(inode));
    EXPECT_EQ(freeData.data.size(), 10);
    EXPECT_EQ(freeData.size, 0);
    EXPECT_EQ(freeData.leaf, nullptr);

    EXPECT_EQ(tree.GetFreeData(FileTree::ShardForInode(inode)).data.size(), 0);
    EXPECT_FALSE(tree.NeedsEviction());
}

TEST(FileTreeCacheTest, ResizeDataReturnsPacketsAndSetsSize)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 1));

    const auto freePackets = tree.ResizeData(inode, 5);

    EXPECT_EQ(freePackets.size(), 10);
    EXPECT_EQ(file.GetSize(), 5);
    EXPECT_EQ(tree.GetFreeData(FileTree::ShardForInode(inode)).data.size(), 0);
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
    std::string BytesOnDisk(const FileTree& tree, const Leaf& file, off_t offset, std::size_t size)
    {
        std::string bytes(size, '\0');
        std::ifstream stream(tree.GetCacheFolder() / file.GetCachePath(), std::ios::binary);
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

    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 'a'));
    tree.AddData(inode, 2 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'b'));

    // Across a packet boundary in block 0.
    const std::string written = "written across packets";
    EXPECT_EQ(tree.ApplyWriteToCache(inode, 1390, Parts(written)).size(), 10) << "the block is in the cache file now";
    const std::string expected = std::string(1390, 'a') + written + std::string((10 * 1400) - 1390 - written.size(), 'a');
    EXPECT_TRUE(file.IsOnDisk(0, expected.size()));
    EXPECT_EQ(BytesOnDisk(tree, file, 0, expected.size()), expected);

    EXPECT_EQ(tree.FinishWrite(inode, 1390, written.size(), false, 3LL * Leaf::BlockSize).size(), 0);
    EXPECT_TRUE(file.IsOnDisk(0, expected.size()));
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(2), PieceStatus::InCache);
    EXPECT_EQ(CachedBytes(tree, inode, 2 * Leaf::BlockSize, 5), "bbbbb");
}

TEST(FileTreeCacheTest, WriteDropsABlockItCannotUpdate)
{
    std::filesystem::create_directories("/tmp/test_cache_tree/cache");
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 'a'));
    tree.AddData(inode, 2 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'b'));

    // Past the cached bytes of block 2: the block goes, block 0 stays.
    const std::string written(100, 'x');
    EXPECT_EQ(tree.ApplyWriteToCache(inode, (2 * Leaf::BlockSize) + (4L * 1400) - 50, Parts(written)).size(), 4);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(2), PieceStatus::NotFound);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(0), PieceStatus::InCache);
    // Block 0 is still counted for eviction.
    EXPECT_EQ(tree.GetFreeData(FileTree::ShardForInode(inode)).data.size(), 10);
}

TEST(FileTreeCacheTest, FailedWriteDropsWhatItCached)
{
    std::filesystem::create_directories("/tmp/test_cache_tree/cache");
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 'a'));
    const std::string written = "lost";
    EXPECT_EQ(tree.ApplyWriteToCache(inode, 100, Parts(written)).size(), 10);

    EXPECT_EQ(tree.FinishWrite(inode, 100, written.size(), true, 3LL * Leaf::BlockSize).size(), 0);
    EXPECT_FALSE(file.IsOnDisk(0, 1));
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(0), PieceStatus::NotFound);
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
        tree.AddData(inode, block * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'a'));
    }

    // The last byte is that before block 2.
    EXPECT_EQ(tree.ReplaceRange(inode, Leaf::BlockSize + 10, Leaf::BlockSize - 10, 4LL * Leaf::BlockSize).size(), 4);
    const auto& status = *file.GetPiecesStatus();
    EXPECT_EQ(status.GetStatus(0), PieceStatus::InCache);
    EXPECT_EQ(status.GetStatus(1), PieceStatus::NotFound);
    EXPECT_EQ(status.GetStatus(2), PieceStatus::InCache);

    EXPECT_EQ(tree.ReplaceRange(inode, 0, 0, 4LL * Leaf::BlockSize).size(), 0) << "nothing was copied";
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(0), PieceStatus::InCache);
    // A block at a time: what is left is still counted for eviction.
    EXPECT_EQ(tree.GetFreeData(FileTree::ShardForInode(inode)).data.size(), 4);
    EXPECT_EQ(tree.GetFreeData(FileTree::ShardForInode(inode)).data.size(), 4);
}

TEST(FileTreeCacheTest, ResizeDataKeepsTheBlocksBeforeTheNewEnd)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 1));
    tree.AddData(inode, 2 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 2));

    // Truncate into block 1: blocks 1 and 2 go, block 0 stays.
    auto freePackets = tree.ResizeData(inode, Leaf::BlockSize + 5);
    EXPECT_EQ(freePackets.size(), 4);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(0), PieceStatus::InCache);
    EXPECT_EQ(file.GetSize(), Leaf::BlockSize + 5);

    // Extend past the old piece count: the status covers the new blocks.
    freePackets = tree.ResizeData(inode, 6LL * Leaf::BlockSize);
    EXPECT_EQ(freePackets.size(), 0);
    EXPECT_GE(file.GetPiecesStatus()->Size(), 7U);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(6), PieceStatus::NotFound);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(0), PieceStatus::InCache);
}

// The client's own truncate: the bytes it cuts off are zero when the file
// grows again, so those blocks need no fetch. generic/014 truncated a file
// 10000 times and fetched 24000 blocks of zeros.
TEST(FileTreeCacheTest, TruncateDataMarksTheCutBlocksZero)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 10LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    const auto& status = *file.GetPiecesStatus();

    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 'a'));
    tree.AddData(inode, 2 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'b'));
    tree.AddData(inode, 5 * Leaf::BlockSize, 4 * 1400UL, MakePackets(4, 'c'));

    // Into block 2: its bytes before the end are not all cached, so it is
    // fetched again; the blocks after it are zeros; block 0 stays.
    EXPECT_EQ(tree.TruncateData(inode, (2 * Leaf::BlockSize) + 5).size(), 8);
    EXPECT_EQ(status.GetStatus(0), PieceStatus::InCache);
    EXPECT_EQ(status.GetStatus(2), PieceStatus::NotFound);
    for (std::size_t index = 3; index <= 9; ++index) {
        EXPECT_EQ(status.GetStatus(index), PieceStatus::Zero) << index;
    }

    // Growing again: everything past the old end is zero as well.
    EXPECT_TRUE(tree.TruncateData(inode, (12 * Leaf::BlockSize) + 7).empty());
    EXPECT_EQ(file.GetSize(), (12 * Leaf::BlockSize) + 7);
    EXPECT_EQ(status.GetStatus(2), PieceStatus::NotFound);
    for (std::size_t index = 3; index <= 12; ++index) {
        EXPECT_EQ(status.GetStatus(index), PieceStatus::Zero) << index;
    }

    // A size the server reports (Resize) may come from another client's
    // writes: nothing becomes Zero, and the Zero blocks it spans are dropped.
    EXPECT_TRUE(tree.ResizeData(inode, 4 * Leaf::BlockSize).empty());
    EXPECT_TRUE(tree.ResizeData(inode, 14 * Leaf::BlockSize).empty());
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
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    const auto& status = *file.GetPiecesStatus();

    EXPECT_TRUE(file.SetInFlight(5));
    const std::string written(100, 'x');
    EXPECT_TRUE(tree.ApplyWriteToCache(inode, 6 * Leaf::BlockSize, Parts(written)).empty());

    EXPECT_TRUE(tree.TruncateData(inode, Leaf::BlockSize).empty());
    EXPECT_EQ(status.GetStatus(4), PieceStatus::Zero);
    // Until its reply arrives and is thrown away.
    EXPECT_EQ(status.GetStatus(5), PieceStatus::InFlight);
    EXPECT_TRUE(file.TakeStaleFetch(5).has_value());
    EXPECT_EQ(status.GetStatus(5), PieceStatus::NotFound);
    EXPECT_EQ(status.GetStatus(6), PieceStatus::NotFound);
    EXPECT_EQ(status.GetStatus(7), PieceStatus::Zero);

    // A write to a Zero block makes it an ordinary block, fetched when read.
    EXPECT_TRUE(tree.ApplyWriteToCache(inode, 7 * Leaf::BlockSize, Parts(written)).empty());
    EXPECT_EQ(status.GetStatus(7), PieceStatus::NotFound);
}

// A block evicted to the cache file and dropped before the disk write ended
// (a write or truncate changed it) must not come back as OnDisk: the copy on
// disk is stale.
TEST(FileTreeCacheTest, EvictedBlockDroppedMeanwhileDoesNotGoOnDisk)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 'a'));
    auto evicted = file.ExtractBlock(0);
    EXPECT_EQ(evicted.data.size(), 10);
    EXPECT_TRUE(file.FinishEviction(0, evicted.eviction));

    tree.AddData(inode, 0, 10 * 1400UL, MakePackets(10, 'a'));
    evicted = file.ExtractBlock(0);
    EXPECT_EQ(evicted.data.size(), 10);
    EXPECT_TRUE(tree.TruncateData(inode, 0).empty());
    EXPECT_FALSE(file.FinishEviction(0, evicted.eviction));
}

TEST(FileTreeCacheTest, GetFreeDataSetsStatusNotFound)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 100LL * 1024 * 1024);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    auto data = MakePackets(1, 0);
    tree.AddData(inode, 0, 1400, std::move(data));

    const auto piecesStatus = file.GetPiecesStatus();
    EXPECT_EQ(piecesStatus->GetStatus(0), PieceStatus::InCache);

    tree.GetFreeData(FileTree::ShardForInode(inode));

    EXPECT_EQ(piecesStatus->GetStatus(0), PieceStatus::NotFound);
}

TEST(FileTreeCacheTest, GetFreeDataSetsCorrectSizeForFullBlock)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, static_cast<uintmax_t>(3 * Leaf::BlockSize));
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    // Enough 1400-byte packets to cover the whole block; the last one only partly.
    constexpr size_t Packets = (Leaf::BlockSize + 1399) / 1400;
    auto data = MakePackets(Packets, 0);
    tree.AddData(inode, 0, static_cast<size_t>(Leaf::BlockSize), std::move(data));

    const auto freeData = tree.GetFreeData(FileTree::ShardForInode(inode));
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
    tree.AddData(inode, 0, 50ULL * 1400, std::move(data));

    const auto freeData = tree.GetFreeData(FileTree::ShardForInode(inode));
    EXPECT_EQ(freeData.data.size(), 50U);
    EXPECT_EQ(freeData.size, 0U);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(0), PieceStatus::NotFound);
}

// Ranges with a hole between them used to be concatenated and written as one
// run from the first range's offset, putting the second range's bytes at the
// wrong file offset.
TEST(FileTreeCacheTest, GetFreeDataDoesNotWriteBlockWithGap)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    // Last block is exactly 3 packets long.
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, static_cast<uintmax_t>(Leaf::BlockSize) + (3ULL * 1400));
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    tree.AddData(inode, Leaf::BlockSize, 1400, MakePackets(1, 1));
    tree.AddData(inode, Leaf::BlockSize + (2L * 1400), 1400, MakePackets(1, 3));

    const auto freeData = tree.GetFreeData(FileTree::ShardForInode(inode));
    EXPECT_EQ(freeData.data.size(), 2U);
    EXPECT_EQ(freeData.size, 0U);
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
    tree.AddData(inode, lastBlockOffset, LastBlockBytes, std::move(data));

    const auto freeData = tree.GetFreeData(FileTree::ShardForInode(inode));
    ASSERT_GT(freeData.data.size(), 0);
    EXPECT_EQ(freeData.size, LastBlockBytes);
}

TEST(FileTreeCacheTest, GetFreeDataEvictsOldestBlock)
{
    FileTree tree("/tmp/test_cache_tree", "/tmp/test_cache_tree/cache");
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 20LL * Leaf::BlockSize);
    auto inode = reinterpret_cast<std::uint64_t>(&file); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    // Add data to blocks 0 and 2
    auto data0 = MakePackets(1, 0);
    tree.AddData(inode, 0, 1400, std::move(data0));

    auto data2 = MakePackets(1, 0);
    tree.AddData(inode, 2 * Leaf::BlockSize, 1400, std::move(data2));

    // GetFreeData should evict block 0 (smallest index)
    const auto freeData = tree.GetFreeData(FileTree::ShardForInode(inode));
    ASSERT_GT(freeData.data.size(), 0);
    EXPECT_EQ(freeData.offset, 0);

    // Block 0 should now be NotFound, block 2 still InCache
    const auto piecesStatus = file.GetPiecesStatus();
    EXPECT_EQ(piecesStatus->GetStatus(0), PieceStatus::NotFound);
    EXPECT_EQ(piecesStatus->GetStatus(2), PieceStatus::InCache);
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
    const size_t shard = FileTree::ShardForInode(inode);

    size_t added = 0;
    size_t returned = 0;

    added += 1;
    returned += tree.AddData(inode, 0, 700, MakePackets(1, 'a')).size(); // short read at the old EOF
    {
        const auto view = tree.GetData(inode, 0, 700); // pinned, as by a pending reply
        ASSERT_EQ(view.spans.size(), 1U);

        added += 2;
        returned += tree.AddData(inode, 0, 2UL * 1400, MakePackets(2, 'b')).size(); // the file grew: retires 'a'
    } // pin released; no further AddData on this file

    for (int i = 0; i < 10; ++i) {
        const auto freeData = tree.GetFreeData(shard);
        if (freeData.data.empty()) {
            break;
        }
        returned += freeData.data.size();
    }

    EXPECT_EQ(returned, added);
    EXPECT_EQ(file.GetFirstBlockIndex(), SIZE_MAX);
}

// New data overlapping the end of a cached range used to be trimmed by whole
// packets (overlap rounded up), while the range grew by the exact non-overlapping
// size. With an overlap that is not a multiple of the packet size, the bytes
// after the old end were shifted: reads returned data from the wrong offset.
TEST(LeafCacheTest, AddDataOverlapInsidePacketKeepsOffsets)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);

    auto first = MakePackets(1, 'a');
    first.splice(MakePackets(1, 'b'));
    leaf.AddData(0, 2800, std::move(first)); // [0, 2800): a..., b...

    auto second = MakePackets(1, 'c');
    second.splice(MakePackets(1, 'd'));
    leaf.AddData(2100, 2800, std::move(second)); // [2100, 4900): c..., d...

    // [2800, 3500) is the tail of 'c', [3500, 4900) is 'd'.
    EXPECT_TRUE(ReadCached(leaf, 2800, 2100) == std::string(700, 'c') + std::string(1400, 'd'));
    EXPECT_TRUE(ReadCached(leaf, 0, 2800) == std::string(1400, 'a') + std::string(1400, 'b'));
}

// Data that lies entirely inside an already cached range adds nothing: its
// packets must come back to the caller. The old trimming instead shrank the
// cached range to `size` (prev + size - overlap), losing cached bytes.
TEST(LeafCacheTest, AddDataAlreadyCachedReturnsPackets)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);

    auto first = MakePackets(3, 'a');
    leaf.AddData(0, 3UL * 1400, std::move(first));

    auto again = MakePackets(1, 'z');
    const auto returned = leaf.AddData(0, 1400, std::move(again));
    EXPECT_EQ(returned.size(), 1U);
    EXPECT_TRUE(ReadCached(leaf, 0, 3UL * 1400) == std::string(3UL * 1400, 'a'));
    // The range must still cover all of [0, 4200) (eviction relies on its size).
    EXPECT_EQ(leaf.ExtractBlock(0).contiguousSize, 3U * 1400);
}

// GetData pins the ranges it returns spans of: a FUSE reply queued on the disk
// thread points straight into those packets. New data fully covering a pinned
// range used to evict it and hand its packets back to the receive pool, where
// recvmmsg overwrites them before the reply is sent.
TEST(LeafCacheTest, AddDataDoesNotReturnPinnedPackets)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);
    leaf.AddData(1400, 1400, MakePackets(1, 'b')); // [1400, 2800)

    const auto view = leaf.GetData(1400, 1400); // pinned, as by a pending reply
    ASSERT_EQ(view.spans.size(), 1U);
    const auto* pinnedPayload = view.spans.front().data;

    const auto returned = leaf.AddData(0, 3UL * 1400, MakePackets(3, 'n')); // covers [1400, 2800)
    for (const auto& packet : returned) {
        EXPECT_NE(static_cast<const void*>(packet->GetPayload().data()), static_cast<const void*>(pinnedPayload));
    }
    EXPECT_EQ(std::string(reinterpret_cast<const char*>(pinnedPayload), 1400), std::string(1400, 'b')); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

// Filling the hole between two ranges merged the following range into the
// previous one. When the following range was pinned, its packets ended up in
// an unpinned range, so the block became evictable (and its packets reusable)
// while a reply still pointed into them.
TEST(LeafCacheTest, AddDataKeepsPinnedPacketsPinned)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);
    leaf.AddData(0, 1400, MakePackets(1, 'a'));
    leaf.AddData(2L * 1400, 1400, MakePackets(1, 'c'));

    const auto view = leaf.GetData(2L * 1400, 1400); // pins [2800, 4200)
    ASSERT_EQ(view.spans.size(), 1U);

    leaf.AddData(1400, 1400, MakePackets(1, 'b')); // fills [1400, 2800)

    EXPECT_EQ(leaf.GetFirstBlockIndex(), SIZE_MAX); // block 0 holds pinned data: not evictable
    EXPECT_TRUE(ReadCached(leaf, 0, 3UL * 1400) == std::string(1400, 'a') + std::string(1400, 'b') + std::string(1400, 'c'));
}

// A range already started at `offset` and was shorter than new data by an
// amount that is not a whole packet: the new range could not be inserted (same
// key) and was handed back, so the bytes past the old range's end were lost
// while the block stayed InCache. A read there got a short reply mid-file,
// which the kernel takes for EOF. The longer data must replace the old range.
TEST(LeafCacheTest, AddDataLongerAtSameOffsetReplacesRange)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);
    leaf.AddData(0, 700, MakePackets(1, 'a')); // [0, 700): e.g. a short read at the old EOF

    const auto returned = leaf.AddData(0, 2UL * 1400, MakePackets(2, 'b')); // the file grew

    EXPECT_EQ(returned.size(), 1U); // the old range's packet
    EXPECT_TRUE(ReadCached(leaf, 0, 2UL * 1400) == std::string(2UL * 1400, 'b'));
}

// Prepending to the following range moved its offset onto the offset of the
// previous range, leaving two ranges with the same key in the ordered set, so
// later lookups found the wrong range. The previous range is covered by the
// new data and must go.
TEST(LeafCacheTest, AddDataPrependOverRangeAtSameOffsetKeepsOrder)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);
    leaf.AddData(0, 1400, MakePackets(1, 'a')); // [0, 1400)
    leaf.AddData(2L * 1400, 1400, MakePackets(1, 'c')); // [2800, 4200)

    const auto returned = leaf.AddData(0, 2UL * 1400, MakePackets(2, 'b')); // [0, 2800), ends where 'c' starts

    EXPECT_EQ(returned.size(), 1U); // the 'a' packet
    EXPECT_TRUE(ReadCached(leaf, 0, 3UL * 1400) == std::string(2UL * 1400, 'b') + std::string(1400, 'c'));
    const auto block = leaf.ExtractBlock(0);
    EXPECT_EQ(block.offset, 0);
    EXPECT_EQ(block.contiguousSize, 3U * 1400);
    EXPECT_EQ(block.data.size(), 3U);
}

// Same as AddDataLongerAtSameOffsetReplacesRange, but a reply still points into
// the old range. Its packets must not be reused while pinned, so the new data
// used to be handed back and the tail lost. The old range must leave the cache
// with its packets intact, and they must come back once the pin is released.
TEST(LeafCacheTest, AddDataLongerAtSameOffsetReplacesPinnedRange)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);
    leaf.AddData(0, 700, MakePackets(1, 'a'));
    const std::byte* pinnedPayload = nullptr;
    {
        const auto view = leaf.GetData(0, 700); // pinned, as by a pending reply
        ASSERT_EQ(view.spans.size(), 1U);
        pinnedPayload = view.spans.front().data;

        const auto returned = leaf.AddData(0, 2UL * 1400, MakePackets(2, 'b'));

        EXPECT_TRUE(returned.empty()); // the pinned packet stays out of the pool
        EXPECT_TRUE(ReadCached(leaf, 0, 2UL * 1400) == std::string(2UL * 1400, 'b'));
        EXPECT_EQ(std::string(reinterpret_cast<const char*>(pinnedPayload), 700), std::string(700, 'a')); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }

    // Pin released: the next AddData hands the old packet back.
    auto returned = leaf.AddData(5L * 1400, 1400, MakePackets(1, 'z'));
    ASSERT_EQ(returned.size(), 1U);
    EXPECT_EQ(static_cast<const void*>(returned.front()->GetPayload().data()), static_cast<const void*>(pinnedPayload));
}

// Same as AddDataPrependOverRangeAtSameOffsetKeepsOrder, but the previous range
// is pinned. The new data must still be cached in full.
TEST(LeafCacheTest, AddDataPrependOverPinnedRangeAtSameOffset)
{
    Leaf leaf("test", std::filesystem::file_type::regular, 10UL * 1400, nullptr);
    leaf.AddData(0, 1400, MakePackets(1, 'a')); // [0, 1400)
    leaf.AddData(2L * 1400, 1400, MakePackets(1, 'c')); // [2800, 4200)
    {
        const auto view = leaf.GetData(0, 1400); // pins 'a'
        ASSERT_EQ(view.spans.size(), 1U);

        const auto returned = leaf.AddData(0, 2UL * 1400, MakePackets(2, 'b'));

        EXPECT_TRUE(returned.empty());
        EXPECT_TRUE(ReadCached(leaf, 0, 3UL * 1400) == std::string(2UL * 1400, 'b') + std::string(1400, 'c'));
        EXPECT_EQ(std::string(reinterpret_cast<const char*>(view.spans.front().data), 1400), std::string(1400, 'a')); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }
    const auto block = leaf.ExtractBlock(0);
    EXPECT_EQ(block.contiguousSize, 3U * 1400);
    EXPECT_EQ(block.data.size(), 3U);
}

} // namespace FastTransport::FileSystem

// A notification about the root ran on the shard of its inode (1) and changed
// the shard of its address, which belongs to another thread. ThreadSanitizer
// sees it.
TEST(FileCacheTest, InvalidatingTheRootTouchesNoOtherShard)
{
    using FastTransport::FileSystem::FileTree;
    using FastTransport::FileSystem::Leaf;
    FileTree tree("/tmp/test_root_shard", "/tmp/test_root_shard_cache");
    const auto inodeOf = [](const Leaf& leaf) { return reinterpret_cast<std::uint64_t>(&leaf); }; // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    const auto shard = FileTree::ShardForInode(inodeOf(tree.GetRoot()));
    Leaf* sameShard = nullptr;
    for (int number = 0; sameShard == nullptr; ++number) {
        auto& leaf = tree.GetRoot().AddChild(std::to_string(number), std::filesystem::file_type::regular, 0);
        if (FileTree::ShardForInode(inodeOf(leaf)) == shard) {
            sameShard = &leaf;
        }
    }
    {
        const std::jthread owner([&] { tree.NoteBlockOnDisk(*sameShard, 0); });
        const std::jthread notified([&] { EXPECT_TRUE(tree.InvalidateData(FastTransport::FileSystem::RootInode).empty()); });
    }
    EXPECT_TRUE(tree.InvalidateData(inodeOf(*sameShard)).empty());
}
