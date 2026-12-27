#include "DiskBlocks.hpp"
#include <gtest/gtest.h>

#include <cstddef>
#include <limits>
#include <optional>
#include <sys/types.h>
#include <utility>

#include "BlockSize.hpp"

using FastTransport::FileSystem::CacheBlockSize;
using FastTransport::FileSystem::DiskBlocks;

namespace {
constexpr auto None = [](std::size_t /*index*/) { return false; };
} // namespace

TEST(DiskBlocksTest, BlocksInUseAreNotFreed)
{
    DiskBlocks blocks;
    EXPECT_EQ(blocks.GetFirstFreeable(None), std::nullopt);
    EXPECT_TRUE(blocks.Add(0));
    EXPECT_FALSE(blocks.Add(0));
    for (std::size_t index = 1; index < 4; ++index) {
        blocks.Add(index);
    }

    // The end of block 0 and the start of block 1.
    auto pin = blocks.Pin(CacheBlockSize - 1, 2);
    const auto same = blocks.Pin(0, 1);
    EXPECT_EQ(blocks.GetFirstFreeable(None), 2U);
    blocks.BeginStore(2);
    EXPECT_EQ(blocks.GetFirstFreeable(None), 3U);
    blocks.BeginStore(3);
    EXPECT_EQ(blocks.GetFirstFreeable(None), std::nullopt);

    pin.reset();
    EXPECT_EQ(blocks.GetFirstFreeable(None), 1U) << "block 0 has another read";
    blocks.Remove(1);
    blocks.FinishStore(2);
    EXPECT_EQ(blocks.GetFirstFreeable(None), 2U);
    EXPECT_EQ(blocks.Count(), 3U);
}

// A page is freed with the last block that has a part of it.
TEST(DiskBlocksTest, HoleGoesToWholePagesNextToFreeBlocks)
{
    constexpr off_t Page = 4096;
    static_assert(CacheBlockSize % Page != 0);
    DiskBlocks blocks;
    for (std::size_t index = 0; index < 3; ++index) {
        blocks.Add(index);
    }
    EXPECT_EQ(blocks.GetHole(1), std::pair(off_t { CacheBlockSize }, off_t { CacheBlockSize }));

    blocks.Remove(0);
    blocks.Remove(2);
    const auto [offset, size] = blocks.GetHole(1);
    EXPECT_EQ(offset % Page, 0);
    EXPECT_EQ((offset + size) % Page, 0);
    EXPECT_LE(offset, CacheBlockSize);
    EXPECT_GE(offset + size, 2 * CacheBlockSize);
    EXPECT_LT(size, CacheBlockSize + (2 * Page));
}

// The end of the block with the largest offset does not fit into off_t.
TEST(DiskBlocksTest, HoleOfTheLastBlockEndsInTheFile)
{
    constexpr off_t Largest = std::numeric_limits<off_t>::max();
    constexpr auto Last = static_cast<std::size_t>(Largest / CacheBlockSize);
    DiskBlocks blocks;
    blocks.Add(Last);
    const auto [offset, size] = blocks.GetHole(Last);
    EXPECT_GT(size, 0);
    EXPECT_LE(offset, Largest - size);
}
