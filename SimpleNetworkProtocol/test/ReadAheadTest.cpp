#include "ReadAhead.hpp"
#include <gtest/gtest.h>

#include <cstddef>
#include <sys/types.h>

#include "BlockSize.hpp"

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

// The window grows only for a reader that has to wait, once per window, and
// starts again when the reader jumps.
TEST(ReadAheadTest, FollowsTheReader)
{
    ReadAhead readAhead;
    constexpr auto Block = static_cast<std::size_t>(CacheBlockSize);
    EXPECT_TRUE(readAhead.NoteRead(0, Block));
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::Min);
    // Reads the kernel sent together at the start of the file.
    readAhead.NoteReaderWaits(1);
    readAhead.NoteReaderWaits(ReadAhead::Min - 1);
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::Min);

    readAhead.NoteReaderWaits(ReadAhead::Min);
    readAhead.NoteReaderWaits(ReadAhead::Min + 1);
    EXPECT_EQ(readAhead.GetBlocks(), 2 * ReadAhead::Min);
    for (std::size_t block = ReadAhead::Min; block < 5000; ++block) {
        readAhead.NoteReaderWaits(block);
    }
    EXPECT_EQ(readAhead.GetBlocks(), ReadAhead::Max);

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
