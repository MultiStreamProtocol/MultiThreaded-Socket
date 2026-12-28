#include "RequestLane.hpp"
#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <stop_token>
#include <string>
#include <vector>

namespace {

using FastTransport::TaskQueue::RequestLane;

// Runs the threads of the writes one step at a time.
class RequestLaneTest : public testing::Test {
protected:
    static constexpr std::size_t Threads = 2;

    void Write(std::uint64_t request, std::uint64_t file)
    {
        RequestLane::Request write { .id = request, .task = {}, .write = {}, .file = [file] { return file; } };
        write.write = [this, request](const std::stop_token&) -> RequestLane::Task {
            return [this, request](const std::stop_token&, RequestLane::Mode mode) {
                log += "w" + std::to_string(request) + " ";
                const bool early = mode == RequestLane::Mode::Early;
                lane.Answer(request, early ? RequestLane::Send {} : [this, request] { log += "a" + std::to_string(request) + " "; }, true);
            };
        };
        lane.Run({}, std::move(write));
    }
    void Other(std::uint64_t request)
    {
        lane.Run({}, { .id = request, .task = [this, request](const std::stop_token&, RequestLane::Mode) { log += "o" + std::to_string(request) + " "; }, .write = {}, .file = {} });
    }
    // The thread does not have to have anything to do.
    void RunThread(std::size_t thread)
    {
        if (const auto written = lane.RunNextWrite({}, thread)) {
            lane.OnWritten({}, *written);
        }
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::string log;
    std::vector<std::size_t> woken;
    RequestLane lane { Threads, [this](std::size_t thread) { woken.push_back(thread); }, [this](std::uint64_t request) { log += "d" + std::to_string(request) + " "; } };
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

TEST_F(RequestLaneTest, AFileStaysWithItsThreadWhileItHasWrites)
{
    Write(1, 10);
    Write(2, 20);
    Write(3, 10);
    Write(4, 10);
    Write(5, 30);
    EXPECT_EQ(woken, (std::vector<std::size_t> { 0, 1, 0, 0, 1 })) << "a new file goes where the fewest wait";
    for (int i = 0; i < 3; ++i) {
        RunThread(0);
    }
    Write(6, 10);
    EXPECT_EQ(woken.back(), 0U);
}

// The client takes an answer as a sign that all requests before it are done.
TEST_F(RequestLaneTest, AnswersKeepTheOrderOfTheRequests)
{
    Write(1, 10);
    Write(2, 20);
    Write(3, 20);
    Other(4);
    RunThread(1);
    RunThread(1);
    EXPECT_EQ(log, "w2 w3 ");
    RunThread(0);
    EXPECT_EQ(log, "w2 w3 w1 d1 a1 d2 a2 d3 a3 o4 ");
}

// An fsync must not end before the client knows how the writes it needs ended.
TEST_F(RequestLaneTest, AnswersAnFsyncNeedsDoNotWait)
{
    Write(1, 10);
    Write(2, 20);
    Write(3, 20);
    RunThread(1);
    auto taken = lane.Take({}, 3);
    ASSERT_TRUE(taken.has_value());
    taken->task({}, RequestLane::Mode::Early); // NOLINT(bugprone-unchecked-optional-access)
    lane.OnEarly({}, 3);
    lane.AnswerNow(std::vector<std::uint64_t> { 2, 3 });
    EXPECT_EQ(log, "w2 w3 a2 ");
    RunThread(0);
    EXPECT_EQ(log, "w2 w3 a2 w1 d1 a1 d2 d3 ") << "each is answered once";
}

// A copy reads one file and writes another.
TEST_F(RequestLaneTest, WriteOfSeveralFilesRunsAlone)
{
    Write(1, 10);
    Write(2, 0);
    Write(3, 20);
    EXPECT_EQ(woken.size(), 1U);
    RunThread(0);
    EXPECT_EQ(woken.size(), 2U);
    RunThread(woken.back());
    EXPECT_EQ(woken.size(), 3U);
    RunThread(woken.back());
    EXPECT_EQ(log, "w1 d1 a1 w2 d2 a2 w3 d3 a3 ");
}
