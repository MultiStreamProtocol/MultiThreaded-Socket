#include "FileCache/ReadPlan.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <ostream>
#include <sys/types.h>
#include <tuple>
#include <utility>

#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "Leaf.hpp"
#include "PayloadParts.hpp"
#include "PieceStatus.hpp"

namespace {

using FastTransport::FileCache::PlanRead;
using FastTransport::FileCache::ReadPlan;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using Kind = ReadPlan::Kind;

constexpr auto BlockSize = static_cast<std::size_t>(Leaf::BlockSize);
constexpr std::size_t FileBlocks = 3;

enum class Block : std::uint8_t {
    Missing,
    InFlight,
    Memory,
    // One packet of it.
    Short,
    Disk,
    Zero,
};

// Blocks 0 and 1 of a file of three.
class ReadPlanTest : public testing::Test {
protected:
    void SetBlock(std::size_t index, Block state)
    {
        auto& blocks = file.Blocks();
        const auto add = [&](std::size_t packets, std::size_t payload) {
            auto data = FastTransport::Test::CreateBuffers(packets);
            for (auto& packet : data) {
                packet->SetPayloadSize(payload);
            }
            (void)blocks.AddData(static_cast<off_t>(index * BlockSize), std::min(packets * payload, BlockSize), std::move(data));
        };
        // Zero to begin with.
        if (state != Block::Zero) {
            blocks.ForgetZeros(index);
        }
        switch (state) {
        case Block::Missing:
        case Block::Zero:
            break;
        case Block::InFlight:
            ASSERT_TRUE(blocks.SetInFlight(index));
            break;
        case Block::Short:
            add(1, 1300);
            break;
        case Block::Memory:
            add(FastTransport::Protocol::CountPackets(BlockSize, FastTransport::Test::PayloadSize()), FastTransport::Test::PayloadSize());
            break;
        case Block::Disk: {
            add(FastTransport::Protocol::CountPackets(BlockSize, FastTransport::Test::PayloadSize()), FastTransport::Test::PayloadSize());
            const auto extracted = blocks.ExtractBlock(index);
            ASSERT_TRUE(blocks.BeginStore(index, extracted.eviction));
            blocks.FinishStore(index, extracted.eviction, true);
            break;
        }
        }
    }
    void SetUp() override { (void)file.Blocks().Truncate(FileBlocks * BlockSize); }

    // NOLINTBEGIN(cppcoreguidelines-non-private-member-variables-in-classes,misc-non-private-member-variables-in-classes)
    FileTree tree { "/tmp/test_read_plan", "/tmp/test_read_plan/cache" };
    Leaf& file = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 0);
    // NOLINTEND(cppcoreguidelines-non-private-member-variables-in-classes,misc-non-private-member-variables-in-classes)
};

struct Expected {
    Block first;
    Block second;
    Kind kind;
    std::size_t block = 0;
} __attribute__((aligned(16)));

// For gtest, which finds it by the type.
void PrintTo(const Expected& expected, std::ostream* stream)
{
    *stream << "blocks " << static_cast<int>(expected.first) << ", " << static_cast<int>(expected.second);
}

class CrossBlockReadTest : public ReadPlanTest, public testing::WithParamInterface<Expected> { };

} // namespace

// 3000 bytes, the first 1000 from block 0: more of block 1 than Short has.
TEST_P(CrossBlockReadTest, EveryPairOfBlocks)
{
    constexpr std::size_t Size = 3000;
    constexpr std::size_t FromFirst = 1000;
    const auto& expected = GetParam();
    SetBlock(0, expected.first);
    SetBlock(1, expected.second);
    const auto before = std::tuple(file.Blocks().GetStatus(0), file.Blocks().GetStatus(1));

    const auto plan = PlanRead(file.Blocks(), static_cast<off_t>(BlockSize - FromFirst), Size);
    EXPECT_EQ(static_cast<int>(plan.kind), static_cast<int>(expected.kind));
    EXPECT_EQ(plan.block, expected.block);
    EXPECT_EQ(std::tuple(file.Blocks().GetStatus(0), file.Blocks().GetStatus(1)), before) << "a plan changes nothing";

    // The part in memory is never cut short.
    const std::size_t inMemory = plan.memory.TotalSize();
    switch (plan.kind) {
    case Kind::Memory:
        EXPECT_EQ(inMemory, Size);
        break;
    case Kind::MemoryThenDisk:
    case Kind::MemoryThenZeros:
        EXPECT_EQ(inMemory, FromFirst);
        break;
    case Kind::DiskThenMemory:
    case Kind::ZerosThenMemory:
        EXPECT_EQ(inMemory, Size - FromFirst);
        break;
    default:
        EXPECT_EQ(inMemory, 0U);
        break;
    }
}

INSTANTIATE_TEST_SUITE_P(ReadPlan, CrossBlockReadTest,
    testing::Values(
        // The first block is missing: it is fetched, whatever the second is.
        Expected { Block::Missing, Block::Missing, Kind::Fetch, 0 },
        Expected { Block::Missing, Block::InFlight, Kind::Fetch, 0 },
        Expected { Block::Missing, Block::Memory, Kind::Fetch, 0 },
        Expected { Block::Missing, Block::Short, Kind::Fetch, 0 },
        Expected { Block::Missing, Block::Disk, Kind::Fetch, 0 },
        Expected { Block::Missing, Block::Zero, Kind::Fetch, 0 },
        Expected { Block::InFlight, Block::Missing, Kind::Fetch, 0 },
        Expected { Block::InFlight, Block::InFlight, Kind::Fetch, 0 },
        Expected { Block::InFlight, Block::Memory, Kind::Fetch, 0 },
        Expected { Block::InFlight, Block::Short, Kind::Fetch, 0 },
        Expected { Block::InFlight, Block::Disk, Kind::Fetch, 0 },
        Expected { Block::InFlight, Block::Zero, Kind::Fetch, 0 },
        // Its last bytes are missing.
        Expected { Block::Short, Block::Missing, Kind::Fetch, 0 },
        Expected { Block::Short, Block::InFlight, Kind::Fetch, 0 },
        Expected { Block::Short, Block::Memory, Kind::Fetch, 0 },
        Expected { Block::Short, Block::Short, Kind::Fetch, 0 },
        Expected { Block::Short, Block::Disk, Kind::Fetch, 0 },
        Expected { Block::Short, Block::Zero, Kind::ForgetZeros, 0 },
        Expected { Block::Memory, Block::Missing, Kind::Fetch, 1 },
        Expected { Block::Memory, Block::InFlight, Kind::Fetch, 1 },
        Expected { Block::Memory, Block::Memory, Kind::Memory, 0 },
        Expected { Block::Memory, Block::Short, Kind::Fetch, 1 },
        Expected { Block::Memory, Block::Disk, Kind::MemoryThenDisk, 1 },
        Expected { Block::Memory, Block::Zero, Kind::MemoryThenZeros, 0 },
        Expected { Block::Disk, Block::Missing, Kind::Fetch, 1 },
        Expected { Block::Disk, Block::InFlight, Kind::Fetch, 1 },
        Expected { Block::Disk, Block::Memory, Kind::DiskThenMemory, 0 },
        // It was taken for all of the second part.
        Expected { Block::Disk, Block::Short, Kind::Fetch, 1 },
        Expected { Block::Disk, Block::Disk, Kind::Disk, 0 },
        Expected { Block::Disk, Block::Zero, Kind::ForgetZeros, 0 },
        Expected { Block::Zero, Block::Missing, Kind::Fetch, 1 },
        Expected { Block::Zero, Block::InFlight, Kind::Fetch, 1 },
        Expected { Block::Zero, Block::Memory, Kind::ZerosThenMemory, 0 },
        Expected { Block::Zero, Block::Short, Kind::ForgetZeros, 0 },
        Expected { Block::Zero, Block::Disk, Kind::ForgetZeros, 0 },
        Expected { Block::Zero, Block::Zero, Kind::Zeros, 0 }));

TEST_F(ReadPlanTest, ReadWithinABlock)
{
    constexpr off_t Offset = 5000;
    constexpr std::size_t Size = 4096;
    const auto plan = [&](Block state) {
        SetBlock(0, state);
        return PlanRead(file.Blocks(), Offset, Size).kind;
    };
    EXPECT_EQ(plan(Block::Zero), Kind::Zeros);
    EXPECT_EQ(plan(Block::Missing), Kind::Fetch);
    EXPECT_EQ(plan(Block::Short), Kind::Fetch);
    EXPECT_EQ(plan(Block::Memory), Kind::Memory);
    EXPECT_EQ(plan(Block::Disk), Kind::Disk);
}

// Longer than the kernel's reads: such zeros are not kept ready for a reply. They are
// read from the cache file, once they are there.
TEST_F(ReadPlanTest, LongReadOfZerosIsFromTheCacheFile)
{
    EXPECT_EQ(PlanRead(file.Blocks(), 0, FileBlocks * BlockSize).kind, Kind::ForgetZeros);
    for (std::size_t index = 0; index < FileBlocks; ++index) {
        file.Blocks().ForgetZeros(index);
    }
    EXPECT_EQ(PlanRead(file.Blocks(), 0, FileBlocks * BlockSize).kind, Kind::Fetch);
    std::filesystem::create_directories(tree.GetCache().GetCacheFolder());
    file.Blocks().StoreZeros(0, FileBlocks * BlockSize);
    EXPECT_EQ(PlanRead(file.Blocks(), 0, FileBlocks * BlockSize).kind, Kind::Disk);
    std::filesystem::remove_all(tree.GetCache().GetCacheFolder());
}

// Regression: the client kept a status per block, and went over all of them. A
// truncate to such a size took all of its memory.
TEST_F(ReadPlanTest, HugeFile)
{
    constexpr off_t Size = std::numeric_limits<off_t>::max();
    constexpr std::size_t ReadSize = 4096;
    constexpr off_t LastRead = Size - static_cast<off_t>(ReadSize);
    constexpr auto Last = static_cast<std::size_t>(Size) / BlockSize;
    static_assert(static_cast<std::size_t>(LastRead) / BlockSize == Last);
    auto& cache = tree.GetCache();
    const auto& blocks = file.Blocks();

    EXPECT_TRUE(cache.TruncateData(file, static_cast<std::uintmax_t>(Size)).empty());
    EXPECT_EQ(PlanRead(blocks, 0, ReadSize).kind, Kind::Zeros);
    EXPECT_EQ(PlanRead(blocks, LastRead, ReadSize).kind, Kind::Zeros);

    // Whether the cache file can have a byte there depends on its file system.
    constexpr std::array Written { std::byte { 'x' } };
    FastTransport::Protocol::PayloadParts data;
    data.Add(Written);
    EXPECT_TRUE(cache.ApplyWriteToCache(file, Size - 2, data).freePackets.empty());
    EXPECT_EQ(blocks.GetStatus(Last), PieceStatus::NotFound);
    EXPECT_EQ(blocks.GetStatus(Last - 1), PieceStatus::Zero);
    EXPECT_EQ(PlanRead(blocks, 0, ReadSize).kind, Kind::Zeros);
    const auto plan = PlanRead(blocks, LastRead, ReadSize);
    EXPECT_EQ(plan.kind, Kind::Fetch);
    EXPECT_EQ(plan.block, Last);
    const auto [begin, end] = blocks.GetMissing(Last);
    if (blocks.HasWrittenRanges(Last)) {
        EXPECT_EQ(begin, end) << "the rest is zeros";
    } else {
        EXPECT_LT(begin, end);
    }
    EXPECT_LE(end, Size);

    EXPECT_TRUE(cache.FinishWrite(file, Size - 2, Written.size(), false, static_cast<std::uintmax_t>(Size)).empty());
    EXPECT_TRUE(cache.TruncateData(file, 0).empty());
    EXPECT_EQ(file.GetSize(), 0U);
    EXPECT_EQ(blocks.GetStatus(Last), PieceStatus::Zero);
}

#endif
