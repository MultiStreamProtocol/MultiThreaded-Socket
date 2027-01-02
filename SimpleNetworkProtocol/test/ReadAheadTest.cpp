#include "ReadAhead.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <deque>
#include <optional>
#include <sys/types.h>
#include <utility>

#include "BlockSize.hpp"

using namespace std::chrono_literals;
using FastTransport::FileSystem::CacheBlockSize;
using FastTransport::FileSystem::ReadAhead;

// Reading ahead only pays off for a reader that goes through the file in order.
TEST(ReadAheadTest, TellsSequentialFromRandomReads)
{
    ReadAhead readAhead;
    constexpr std::size_t ReadSize = 4096;
    EXPECT_TRUE(readAhead.NoteRead(0, ReadSize));
    EXPECT_TRUE(readAhead.NoteRead(ReadSize, ReadSize));
    // A small gap (the kernel's readahead got ahead of the reads) still counts.
    EXPECT_TRUE(readAhead.NoteRead(3 * ReadSize, ReadSize));
    EXPECT_FALSE(readAhead.NoteRead(50 * CacheBlockSize, ReadSize));
    EXPECT_FALSE(readAhead.NoteRead(10 * CacheBlockSize, ReadSize));
    // In order there too, but only after some reads.
    std::size_t read = ReadSize;
    for (; read + ReadSize < ReadAhead::MinRun; read += ReadSize) {
        EXPECT_FALSE(readAhead.NoteRead((10 * CacheBlockSize) + static_cast<off_t>(read), ReadSize)) << read;
    }
    EXPECT_TRUE(readAhead.NoteRead((10 * CacheBlockSize) + static_cast<off_t>(read), ReadSize));
    // Back to the start of the file: a new pass.
    EXPECT_TRUE(readAhead.NoteRead(0, ReadSize));
}

// Regression guard: two small reads in one block made the client fetch 4 MB.
TEST(ReadAheadTest, SmallReadsNearEachOtherAreNotInOrder)
{
    ReadAhead readAhead;
    constexpr off_t ReadSize = 4096;
    for (off_t place = 100 * CacheBlockSize; place < 1000 * CacheBlockSize; place += 100 * CacheBlockSize) {
        EXPECT_FALSE(readAhead.NoteRead(place, ReadSize));
        EXPECT_FALSE(readAhead.NoteRead(place + ReadSize, ReadSize));
        for (off_t next = 5; next < 30; next += 5) {
            EXPECT_FALSE(readAhead.NoteRead(place + (next * ReadSize), ReadSize));
        }
    }
}

// The window grows only for a reader that has to wait, with the blocks that come, and
// starts again when the reader jumps.
TEST(ReadAheadTest, FollowsTheReader)
{
    ReadAhead readAhead;
    constexpr auto Block = static_cast<std::size_t>(CacheBlockSize);
    EXPECT_TRUE(readAhead.NoteRead(0, Block));
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::Min);
    const auto arrive = [&](std::size_t from, std::size_t count) {
        for (std::size_t block = from; block < from + count; ++block) {
            readAhead.NoteArrival(block, ReadAhead::clock::time_point { 1h });
        }
    };
    // Reads the kernel sent together at the start of the file: nothing came yet.
    readAhead.NoteReaderWaits(1);
    readAhead.NoteReaderWaits(ReadAhead::Min - 1);
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::Min);
    // It does not wait any more.
    arrive(0, ReadAhead::Min);
    EXPECT_LE(readAhead.GetBlocks(), 4 * ReadAhead::Min);
    for (std::size_t block = ReadAhead::Min; block < 5000; ++block) {
        readAhead.NoteReaderWaits(block);
        arrive(block, 1);
    }
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::MaxUnmeasured);
    const auto before = readAhead.GetBlocks();
    arrive(5000, 1000);
    EXPECT_EQ(readAhead.GetBlocks(), before);

    // Out of order, but not a jump.
    (void)readAhead.NoteRead(5002 * CacheBlockSize, Block);
    readAhead.NoteReaderWaits(5002);
    EXPECT_FALSE(readAhead.NoteRead(5000 * CacheBlockSize, Block));
    EXPECT_TRUE(readAhead.NoteRead(5001 * CacheBlockSize, Block));

    EXPECT_FALSE(readAhead.NoteRead(100 * CacheBlockSize, Block));
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::Min);
    readAhead.NoteReaderWaits(100);
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::Min);
}

// It grew only when the reader came to the end of the window. A lost packet holds the reader
// for several round trips: nothing was asked for meanwhile, and the link was idle.
TEST(ReadAheadTest, GrowsWhileTheReaderWaitsForALostBlock)
{
    ReadAhead readAhead;
    constexpr std::size_t Lost = ReadAhead::Min;
    const ReadAhead::clock::time_point now { 1h };
    EXPECT_TRUE(readAhead.NoteRead(0, Lost * static_cast<std::size_t>(CacheBlockSize)));
    readAhead.NoteReaderWaits(Lost);
    EXPECT_EQ(readAhead.TakeWidened(), std::nullopt);
    std::size_t block = Lost + 1;
    for (std::size_t blocks = ReadAhead::Min; blocks < 4 * ReadAhead::Min; blocks *= 2) {
        EXPECT_EQ(readAhead.GetBlocks(), blocks);
        for (std::size_t i = 0; i < blocks / ReadAhead::WidenAfter; ++i) {
            readAhead.NoteArrival(block++, now);
        }
        EXPECT_EQ(readAhead.GetBlocks(), 2 * blocks);
        EXPECT_EQ(readAhead.TakeWidened(), Lost) << "more are asked for from there";
        EXPECT_EQ(readAhead.TakeWidened(), std::nullopt) << "once";
    }
}

// One that needs the first bytes of a large file may wait there for a lost packet too.
TEST(ReadAheadTest, DoesNotGrowAtTheStartOfTheFile)
{
    ReadAhead readAhead;
    EXPECT_TRUE(readAhead.NoteRead(0, 4096));
    readAhead.NoteReaderWaits(1);
    for (std::size_t block = 2; block < 1000; ++block) {
        readAhead.NoteArrival(block, ReadAhead::clock::time_point { 1h });
    }
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::Min);
}

namespace {

// A reader faster than the network: blocks come one after another, `perBlock` apart, the
// first after `roundTrip`. Returns how far ahead it fetches after a while.
std::size_t ReadOver(ReadAhead::clock::duration roundTrip, ReadAhead::clock::duration perBlock, ReadAhead::clock::duration delay)
{
    ReadAhead readAhead;
    ReadAhead::clock::time_point now { 1h };
    auto free = now;
    std::size_t asked = 0;
    std::deque<std::pair<std::size_t, ReadAhead::clock::time_point>> onWay;
    for (std::size_t reader = 0; reader < 20000; ++reader) {
        for (; asked <= reader + readAhead.GetBlocks(); ++asked) {
            readAhead.NoteFetch(asked, now);
            free = std::max(free, now) + perBlock;
            // The first ones are not delayed: there is no packet before them to be lost.
            onWay.emplace_back(asked, free + roundTrip + (asked < 10 ? 0ms : delay));
        }
        readAhead.NoteReaderWaits(reader);
        now = std::max(now, onWay.front().second);
        readAhead.NoteArrival(onWay.front().first, now);
        onWay.pop_front();
    }
    return readAhead.GetBlocks();
}

} // namespace

// 24 MB are too few for a fast link with a long round trip, all the more after lost packets.
TEST(ReadAheadTest, GrowsWithTheLink)
{
    // 128 KB in 1.1 ms are 1 Gbit/s: in 100 ms 91 blocks, in 350 ms 318.
    EXPECT_GT(ReadOver(100ms, 1100us, 250ms), 400U);
    EXPECT_GE(ReadOver(100ms, 110us, 250ms), ReadAhead::MaxNear);
}

// With 2 % loss and a round trip of 100 ms 256 MB ran out while the reader waited for a lost
// packet, however much memory the client had. Twice as much made reads slower with 50 ms.
TEST(ReadAheadTest, GoesFurtherOnlyIfTheLinkHoldsThatMuch)
{
    // 128 KB in 110 us are 10 Gbit/s.
    EXPECT_GT(ReadOver(100ms, 110us, 0ms), ReadAhead::MaxNear * 3 / 2);
    EXPECT_EQ(ReadOver(50ms, 110us, 0ms), ReadAhead::MaxNear);
    EXPECT_EQ(ReadOver(200ms, 110us, 0ms), ReadAhead::Max);
}

// A block that was lost four times made the client ask for a quarter of what the link holds.
TEST(ReadAheadTest, OneSlowBlockDoesNotNarrowIt)
{
    ReadAhead readAhead;
    ReadAhead::clock::time_point now { 1h };
    // A block is watched, `blocks` of them came with it.
    const auto fetch = [&](std::size_t blocks, ReadAhead::clock::duration time) {
        readAhead.NoteFetch(0, now);
        for (std::size_t block = 1; block < blocks; ++block) {
            readAhead.NoteArrival(block, now);
        }
        now += time;
        readAhead.NoteArrival(0, now);
    };
    fetch(1000, 100ms);
    for (std::size_t block = 0; block < 5000; ++block) {
        readAhead.NoteReaderWaits(block);
        readAhead.NoteArrival(block, now);
    }
    ASSERT_GT(readAhead.GetBlocks(), 1500U);
    const auto before = readAhead.GetBlocks();
    fetch(300, 600ms);
    EXPECT_EQ(readAhead.GetBlocks(), before);
    // Slow for longer: so is the link.
    for (int i = 0; i < 10; ++i) {
        fetch(300, 600ms);
    }
    EXPECT_LT(readAhead.GetBlocks(), 500U);
}

// Regression guard: 200 MB were still on their way after the reader had stopped, and a write
// waited 5 s for them.
TEST(ReadAheadTest, DoesNotFloodASlowLink)
{
    EXPECT_EQ(ReadOver(40ms, 2800us, 0ms), ReadAhead::MaxUnmeasured) << "46 MB/s";
    EXPECT_EQ(ReadOver(100ms, 110ms, 0ms), ReadAhead::MaxUnmeasured) << "10 Mbit/s";
    EXPECT_EQ(ReadOver(200us, 50us, 0ms), ReadAhead::MaxUnmeasured) << "a local link";
}
