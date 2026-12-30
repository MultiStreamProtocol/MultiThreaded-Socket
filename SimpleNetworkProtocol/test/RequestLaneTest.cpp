#include "RequestLane.hpp"
#include "WrittenPlace.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

using FastTransport::TaskQueue::RequestLane;
using FastTransport::TaskQueue::WrittenPlace;

// Runs the threads of the writes one step at a time.
class RequestLaneTest : public testing::Test {
protected:
    static constexpr std::size_t Threads = 2;

    void Write(std::uint64_t request, std::uint64_t file) { WriteAt(request, { .file = file }); }
    void WriteAt(std::uint64_t request, WrittenPlace place)
    {
        RequestLane::Request write { .id = request, .task = {}, .write = {}, .place = [place] { return place; } };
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
        lane.Run({}, { .id = request, .task = [this, request](const std::stop_token&, RequestLane::Mode) { log += "o" + std::to_string(request) + " "; }, .write = {}, .place = {} });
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

// Regression guard: while an fsync took the first of two writes out, the thread ran the
// second. Where both wrote, the old bytes stayed.
TEST_F(RequestLaneTest, NoWriteRunsBeforeOneThatIsTakenOut)
{
    constexpr std::uint64_t Rounds = 3000;
    constexpr std::uint64_t Writes = 6;
    std::mutex mutex;
    std::vector<std::uint64_t> order;
    RequestLane both { 1, [](std::size_t) { }, [](std::uint64_t) { } };
    const auto run = [&](std::uint64_t request) {
        const std::scoped_lock lock(mutex);
        order.push_back(request);
    };
    std::uint64_t next = 1;
    for (std::uint64_t round = 0; round < Rounds; ++round) {
        std::vector<std::uint64_t> requests;
        for (std::uint64_t index = 0; index < Writes; ++index, ++next) {
            requests.push_back(next);
            RequestLane::Request write { .id = next, .task = {}, .write = {}, .place = [] { return WrittenPlace { .file = 10 }; } };
            write.write = [&, request = next](const std::stop_token&) -> RequestLane::Task {
                return [&, request](const std::stop_token&, RequestLane::Mode) {
                    run(request);
                    both.Answer(request, {}, true);
                };
            };
            both.Run({}, std::move(write));
        }
        std::vector<std::uint64_t> written;
        std::atomic<bool> begun = false;
        std::jthread thread([&] {
            begun = true;
            while (const auto request = both.RunNextWrite({}, 0)) {
                written.push_back(*request);
            }
        });
        while (!begun) {
        }
        auto taken = both.TakeAll({}, requests);
        thread.join();
        for (const std::uint64_t request : written) {
            both.OnWritten({}, request);
        }
        for (std::size_t index = 0; index < requests.size(); ++index) {
            if (auto& write = taken.at(index); write) {
                write->task({}, RequestLane::Mode::Early);
                both.OnEarly({}, requests.at(index));
            }
        }
    }
    EXPECT_EQ(order.size(), Rounds * Writes);
    EXPECT_TRUE(std::ranges::is_sorted(order));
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

// They wait for the disk, not for the kernel's lock.
TEST_F(RequestLaneTest, WritesPastThePageCacheRunBesideEachOther)
{
    WriteAt(1, { .file = 10, .handle = 1, .begin = 0, .end = 100 });
    WriteAt(2, { .file = 10, .handle = 1, .begin = 100, .end = 200 });
    WriteAt(3, { .file = 10, .handle = 1, .begin = 300, .end = 400 });
    EXPECT_EQ(woken, (std::vector<std::size_t> { 0, 1, 0 }));
    RunThread(1);
    Other(4);
    EXPECT_EQ(log, "w2 ");
    RunThread(0);
    RunThread(0);
    EXPECT_EQ(log, "w2 w1 d1 a1 d2 a2 w3 d3 a3 o4 ");
}

// Two with the same bytes must keep their order. The answer to the last one tells the
// size of the file, so it must not end before one that makes the file longer.
TEST_F(RequestLaneTest, WriteThatDoesNotFollowTheOthersOfItsFileWaits)
{
    const std::vector<WrittenPlace> places {
        { .file = 10, .handle = 1, .begin = 199, .end = 300 }, // the same byte
        { .file = 10, .handle = 1, .begin = 0, .end = 100 }, // before it
        { .file = 10, .handle = 2, .begin = 200, .end = 300 }, // another handle
        { .file = 10 }, // through the page cache
    };
    std::uint64_t request = 0;
    for (const auto& place : places) {
        woken.clear();
        WriteAt(++request, { .file = 10, .handle = 1, .begin = 100, .end = 200 });
        WriteAt(++request, place);
        ASSERT_EQ(woken.size(), 1U) << request;
        RunThread(woken.front());
        ASSERT_EQ(woken.size(), 2U) << request;
        RunThread(woken.back());
    }
}

TEST_F(RequestLaneTest, WritePastThePageCacheWaitsForThoseInOrder)
{
    Write(1, 10);
    Write(2, 10);
    WriteAt(3, { .file = 10, .handle = 1, .begin = 100, .end = 200 });
    Write(4, 20);
    EXPECT_EQ(woken.size(), 2U);
    RunThread(0);
    EXPECT_EQ(woken.size(), 2U);
    RunThread(0);
    EXPECT_EQ(woken.size(), 4U);
}
