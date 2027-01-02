#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <sys/types.h>
#include <utility>

#include "BlockSize.hpp"
#include "KernelWindow.hpp"
#include "ReadAhead.hpp"

namespace {

using FastTransport::FileSystem::CacheBlockSize;
using FastTransport::FileSystem::KernelWindow;
using FastTransport::FileSystem::ReadAhead;

constexpr std::size_t KernelRead = 128UL * 1024;
constexpr std::uintmax_t FileSize = 100UL * 1024 * 1024;
constexpr off_t PageSize = 4096;

// The first reads, up to where the kernel begins. Returns where they end.
off_t ReadFirst(KernelWindow& window)
{
    off_t offset = 0;
    for (; offset < 2 * KernelWindow::MinRun; offset += static_cast<off_t>(KernelRead)) {
        window.NoteReader(offset, KernelRead);
    }
    return offset;
}

// Takes the parts there are. Returns where they end.
off_t TakeAll(KernelWindow& window, std::uintmax_t fileSize)
{
    off_t end = 0;
    while (const auto part = window.TakeNext(fileSize)) {
        EXPECT_LT(part->first, part->second);
        end = part->second;
    }
    return end;
}

} // namespace

// The kernel asks for the page that is left out of each part: without one, the client would not
// learn that the application got there, and the rest of the file would be read as before.
TEST(KernelWindowTest, LeavesOutAPageOfEachPart)
{
    KernelWindow window;
    const off_t read = ReadFirst(window);
    off_t expected = 0;
    int parts = 0;
    while (const auto part = window.TakeNext(FileSize)) {
        if (parts++ > 0) {
            EXPECT_EQ(part->first, expected + PageSize);
            EXPECT_EQ(expected % KernelWindow::Part, 0);
        }
        expected = part->second;
    }
    EXPECT_GE(parts, 2);
    EXPECT_LE(expected, KernelWindow::Size + read);

    // The application got to the first page that is left out.
    window.NoteReader(KernelWindow::Part, PageSize);
    const auto next = window.TakeNext(FileSize);
    ASSERT_TRUE(next);
    EXPECT_EQ(next->first, expected + PageSize);
}

TEST(KernelWindowTest, EndsWithTheFile)
{
    constexpr std::uintmax_t Size = (10UL * 1024 * 1024) + 5;
    KernelWindow window;
    ReadFirst(window);
    EXPECT_EQ(TakeAll(window, Size), static_cast<off_t>(Size));
    EXPECT_FALSE(window.TakeNext(Size));
}

// Opening the file again costs more than it saves.
TEST(KernelWindowTest, LeavesSmallFilesAlone)
{
    KernelWindow window;
    ReadFirst(window);
    EXPECT_FALSE(window.TakeNext(KernelWindow::MinRest));
}

// A look at the start of a large file fetched 16 MB.
TEST(KernelWindowTest, WaitsForAReaderThatGoesOn)
{
    KernelWindow window;
    window.NoteReader(0, KernelRead);
    EXPECT_FALSE(window.TakeNext(FileSize));
    window.NoteReader(0, static_cast<std::size_t>(KernelWindow::MinRun));
    EXPECT_LE(TakeAll(window, FileSize), KernelWindow::MinRun * (KernelWindow::MaxGain + 1));
}

TEST(KernelWindowTest, BeginsAgainWithTheReader)
{
    KernelWindow window;
    ReadFirst(window);
    const off_t end = TakeAll(window, FileSize);

    // Faster than what reads ahead.
    window.NoteReader(end, KernelRead);
    const auto part = window.TakeNext(FileSize);
    ASSERT_TRUE(part);
    EXPECT_GE(part->first, end + static_cast<off_t>(KernelRead) + KernelWindow::Lead);

    // From the start of the file.
    ReadFirst(window);
    const auto first = window.TakeNext(FileSize);
    ASSERT_TRUE(first);
    EXPECT_LT(first->first, KernelWindow::Part);
}

// The client does not see the reads between: the next one it sees is at the page left out.
TEST(KernelWindowTest, AReaderOfWhatTheKernelHasReadsInOrder)
{
    ReadAhead readAhead;
    EXPECT_TRUE(readAhead.NoteRead(0, static_cast<std::size_t>(2 * KernelWindow::MinRun)));
    readAhead.GetKernelWindow().NoteReader(0, static_cast<std::size_t>(2 * KernelWindow::MinRun));
    TakeAll(readAhead.GetKernelWindow(), FileSize);
    EXPECT_TRUE(readAhead.NoteRead(KernelWindow::Part, PageSize));
    EXPECT_TRUE(readAhead.NoteRead(2 * KernelWindow::Part, PageSize));
}

// Once a file was read to its end, every read further on than the last one would count as in
// order, and each would fetch megabytes.
TEST(KernelWindowTest, ReadsHereAndThereAfterAWholePassAreNotInOrder)
{
    ReadAhead readAhead;
    for (off_t offset = 0; std::cmp_less(offset, FileSize); offset += static_cast<off_t>(KernelRead)) {
        EXPECT_TRUE(readAhead.NoteRead(offset, KernelRead));
        readAhead.GetKernelWindow().NoteReader(offset, KernelRead);
        TakeAll(readAhead.GetKernelWindow(), FileSize);
    }
    EXPECT_FALSE(readAhead.NoteRead(10 * CacheBlockSize, PageSize));
    EXPECT_FALSE(readAhead.NoteRead(30 * CacheBlockSize, PageSize));
    EXPECT_FALSE(readAhead.NoteRead(50 * CacheBlockSize, PageSize));
}
