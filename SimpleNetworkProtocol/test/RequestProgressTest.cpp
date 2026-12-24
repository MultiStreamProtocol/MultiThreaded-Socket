#include "RequestProgress.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <string>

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

#endif // __linux__
