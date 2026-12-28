#include "RequestProgress.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <ios>
#include <limits>
#include <string>
#include <sys/stat.h>

namespace {

using FastTransport::TaskQueue::RequestProgress;

class RequestProgressTest : public testing::Test {
public:
    RequestProgressTest()
    {
        std::string name = "/tmp/request_progress_XXXXXX";
        directory = mkdtemp(name.data());
    }
    RequestProgressTest(const RequestProgressTest&) = delete;
    RequestProgressTest(RequestProgressTest&&) = delete;
    RequestProgressTest& operator=(const RequestProgressTest&) = delete;
    RequestProgressTest& operator=(RequestProgressTest&&) = delete;
    ~RequestProgressTest() override { std::filesystem::remove_all(directory); }

protected:
    std::filesystem::path directory; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

constexpr std::uint64_t Client = 11;

} // namespace

TEST_F(RequestProgressTest, NextRunKnowsWhatWasDone)
{
    {
        RequestProgress first(directory / "new" / "progress");
        first.SetClient(Client);
        EXPECT_EQ(first.GetDone(), 0U);
        EXPECT_EQ(first.GetBegun(), 0U);
        first.Begin(3);
        first.Finish(3, 0);
        first.Begin(4);
        first.Finish(4, ENOSPC);
        first.Begin(6);
        EXPECT_EQ(first.GetDone(), 0U) << "about the run before only";
    }
    RequestProgress second(directory / "new" / "progress");
    second.SetClient(Client);
    EXPECT_EQ(second.GetDone(), 4U);
    EXPECT_EQ(second.GetBegun(), 6U);
    EXPECT_EQ(second.GetError(3), 0);
    EXPECT_EQ(second.GetError(4), ENOSPC);
}

// Writes to different files run at the same time: a later one may be done first.
TEST_F(RequestProgressTest, WriteDoneBeforeAnEarlierOneMayBeDoneAgain)
{
    {
        RequestProgress first(directory / "progress");
        first.SetClient(Client);
        first.Begin(3);
        first.Begin(5);
        first.NoteError(5, ENOSPC);
        first.Begin(4);
    }
    {
        RequestProgress second(directory / "progress");
        second.SetClient(Client);
        EXPECT_EQ(second.GetDone(), 0U);
        EXPECT_EQ(second.GetBegun(), 5U);
        second.NoteDone(3);
        second.NoteDone(5);
    }
    RequestProgress third(directory / "progress");
    third.SetClient(Client);
    EXPECT_EQ(third.GetDone(), 5U);
    EXPECT_EQ(third.GetError(5), ENOSPC);
}

// What an fsync had done ahead of its order does not count for those before it.
TEST_F(RequestProgressTest, RequestsDoneEarlyAreRememberedOneByOne)
{
    using Early = RequestProgress::Early;
    {
        RequestProgress first(directory / "progress");
        first.SetClient(Client);
        first.Begin(3);
        first.Finish(3, 0);
        first.BeginEarly(7);
        first.FinishEarly(7, 0);
        first.BeginEarly(8);
        first.FinishEarly(8, ENOSPC);
        first.BeginEarly(9);
        EXPECT_EQ(first.GetEarly(6), Early::No);
    }
    RequestProgress second(directory / "progress");
    second.SetClient(Client);
    EXPECT_EQ(second.GetDone(), 3U);
    EXPECT_EQ(second.GetEarly(6), Early::No);
    EXPECT_EQ(second.GetEarly(7), Early::Done);
    EXPECT_EQ(second.GetEarly(8), Early::Done);
    EXPECT_EQ(second.GetError(8), ENOSPC);
    EXPECT_EQ(second.GetEarly(9), Early::Begun);

    // The system went down: what was written may be lost.
    second.ForgetBoot();
    second.SetClient(Client);
    EXPECT_EQ(second.GetEarly(7), Early::Begun);
}

TEST_F(RequestProgressTest, PlacesOfEarlyRequestsAreUsedAgain)
{
    using Early = RequestProgress::Early;
    RequestProgress progress(directory / "progress");
    progress.SetClient(Client);
    std::uint64_t request = 1;
    const auto fill = [&] {
        for (std::size_t i = 0; i < RequestProgress::MaxEarly; ++i) {
            ++request;
            progress.BeginEarly(request);
            progress.FinishEarly(request, 0);
        }
    };
    fill();
    EXPECT_EQ(progress.GetEarly(2), Early::Done);
    // Those before are done: by a change, or by a request that changes nothing.
    progress.Finish(++request, 0);
    fill();
    EXPECT_EQ(progress.GetEarly(request), Early::Done);
    progress.NotePassed(++request);
    fill();
    EXPECT_EQ(progress.GetEarly(request), Early::Done);
}

TEST_F(RequestProgressTest, AnotherClientBeginsAnew)
{
    RequestProgress progress(directory / "progress");
    progress.SetClient(Client);
    progress.Begin(5);
    progress.Finish(5, EACCES);
    progress.SetClient(Client + 1);
    EXPECT_EQ(progress.GetDone(), 0U);
    EXPECT_EQ(progress.GetBegun(), 0U);
    EXPECT_EQ(progress.GetError(5), 0);
}

// Its journal may come after other clients were there.
TEST_F(RequestProgressTest, LastClientsAreRemembered)
{
    {
        RequestProgress progress(directory / "progress");
        EXPECT_FALSE(progress.Knows(Client));
        EXPECT_TRUE(progress.SetClient(Client));
        progress.Begin(4);
        progress.Finish(4, EACCES);
        for (std::uint64_t i = 1; i < RequestProgress::MaxClients; ++i) {
            EXPECT_TRUE(progress.SetClient(Client + i));
            progress.Finish(i, 0);
        }
        EXPECT_FALSE(progress.SetClient(Client + RequestProgress::MaxClients - 1)) << "the same again";
    }
    RequestProgress progress(directory / "progress");
    EXPECT_TRUE(progress.Knows(Client));
    EXPECT_TRUE(progress.SetClient(Client));
    EXPECT_EQ(progress.GetDone(), 4U);
    EXPECT_EQ(progress.GetError(4), EACCES);
    // One too many: the one that was away the longest is dropped.
    progress.SetClient(Client + 1000);
    EXPECT_TRUE(progress.Knows(Client));
    EXPECT_FALSE(progress.Knows(Client + 1));
}

// The disk may have the changes of later requests than the file tells.
TEST_F(RequestProgressTest, AfterARebootLaterRequestsMayBeDone)
{
    RequestProgress progress(directory / "progress");
    progress.SetClient(Client);
    progress.Begin(5);
    progress.Finish(5, 0);
    progress.ForgetBoot();
    progress.SetClient(Client);
    EXPECT_EQ(progress.GetDone(), 5U);
    EXPECT_EQ(progress.GetBegun(), std::numeric_limits<std::uint64_t>::max());
}

// A page without a block is a SIGBUS when it is written and the disk is full.
TEST_F(RequestProgressTest, SpaceIsReservedAtOnce)
{
    const RequestProgress progress(directory / "progress");
    struct stat status {};
    ASSERT_EQ(stat((directory / "progress").c_str(), &status), 0);
    EXPECT_GT(status.st_size, 0);
    EXPECT_GE(status.st_blocks * 512, status.st_size);
}

TEST_F(RequestProgressTest, FileOfAnotherVersionIsNotUsed)
{
    {
        RequestProgress first(directory / "progress");
        first.SetClient(Client);
        first.SetClient(Client + 1);
        first.Begin(5);
        first.Finish(5, EACCES);
    }
    {
        std::fstream file(directory / "progress", std::ios::in | std::ios::out | std::ios::binary);
        file.write("SNPPROG0", 8);
        ASSERT_TRUE(file.flush().good());
    }
    RequestProgress second(directory / "progress");
    // Not the first client: without a magic number its ID was in these bytes.
    EXPECT_FALSE(second.Knows(Client + 1));
    second.SetClient(Client + 1);
    EXPECT_EQ(second.GetDone(), 0U);
    EXPECT_EQ(second.GetError(5), 0);
    EXPECT_EQ(second.GetBegun(), std::numeric_limits<std::uint64_t>::max()) << "its requests may have been done";
}

// The server may be started again before the client comes.
TEST_F(RequestProgressTest, ResetIsRememberedUntilAClientComes)
{
    std::ofstream(directory / "progress") << "short";
    {
        const RequestProgress first(directory / "progress");
    }
    RequestProgress second(directory / "progress");
    second.SetClient(Client);
    EXPECT_EQ(second.GetBegun(), std::numeric_limits<std::uint64_t>::max());
    second.SetClient(Client + 1);
    EXPECT_EQ(second.GetBegun(), 0U);
}

#endif // __linux__
