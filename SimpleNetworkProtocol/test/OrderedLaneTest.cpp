#include "OrderedLane.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

using FastTransport::TaskQueue::OrderedLane;

} // namespace

TEST(OrderedLaneTest, ResultsGoOnInTheOrderOfTheirPlaces)
{
    std::string log;
    OrderedLane lane;
    auto first = lane.Reserve();
    auto second = lane.Reserve();
    auto third = lane.Reserve();

    third.Complete([&log] noexcept { log += '3'; });
    second.Complete([&log] noexcept { log += '2'; });
    EXPECT_EQ(log, "") << "the first one has not ended";
    first.Complete([&log] noexcept { log += '1'; });
    EXPECT_EQ(log, "123");

    lane.Reserve().Complete([&log] noexcept { log += '4'; });
    EXPECT_EQ(log, "1234") << "nothing is before it";
}

TEST(OrderedLaneTest, WorkThatFailedDoesNotHoldUpTheRest)
{
    std::string log;
    OrderedLane lane;
    std::optional<OrderedLane::Place> failed(lane.Reserve());
    lane.Reserve().Complete([&log] noexcept { log += '2'; });
    EXPECT_EQ(log, "");
    // As when the job that has it throws.
    failed.reset();
    EXPECT_EQ(log, "2");
}

TEST(OrderedLaneTest, AMovedPlaceIsCompleteOnce)
{
    std::string log;
    OrderedLane lane;
    {
        auto place = lane.Reserve();
        auto moved = std::move(place);
        lane.Reserve().Complete([&log] noexcept { log += '2'; });
        place.Complete([&log] noexcept { log += "wrong"; }); // NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved,clang-analyzer-cplusplus.Move): that is the test
        EXPECT_EQ(log, "");
        moved.Complete([&log] noexcept { log += '1'; });
        moved.Complete([&log] noexcept { log += "wrong"; });
    }
    EXPECT_EQ(log, "12");
}

TEST(OrderedLaneTest, AReleaseMayUseTheLane)
{
    std::string log;
    OrderedLane lane;
    auto first = lane.Reserve();
    auto second = lane.Reserve();
    first.Complete([&] noexcept {
        log += '1';
        lane.Reserve().Complete([&log] noexcept { log += '3'; });
        second.Complete([&log] noexcept { log += '2'; });
    });
    EXPECT_EQ(log, "123");
}

// A thread that is passing results on does not keep the others from ending theirs.
TEST(OrderedLaneTest, NobodyWaitsForAThreadThatPassesResultsOn)
{
    OrderedLane lane;
    auto first = lane.Reserve();
    auto second = lane.Reserve();
    std::atomic<bool> begun = false;
    std::atomic<bool> secondLeft = false;
    std::string log;
    std::jthread slow([&] {
        first.Complete([&] noexcept {
            begun = true;
            begun.notify_all();
            secondLeft.wait(false);
            log += '1';
        });
    });
    begun.wait(false);
    second.Complete([&log] noexcept { log += '2'; });
    secondLeft = true;
    secondLeft.notify_all();
    slow.join();
    EXPECT_EQ(log, "12");
}

TEST(OrderedLaneTest, ManyThreadsKeepTheOrder)
{
    constexpr std::size_t Threads = 4;
    constexpr std::size_t Pieces = 20000;
    OrderedLane lane;
    std::mutex mutex;
    std::size_t next = 0;
    // Not locked: only one thread at a time may pass results on.
    std::vector<std::size_t> released;
    {
        std::array<std::jthread, Threads> threads;
        for (auto& thread : threads) {
            thread = std::jthread([&] {
                while (true) {
                    std::unique_lock lock(mutex);
                    if (next == Pieces) {
                        return;
                    }
                    const std::size_t piece = next++;
                    auto place = lane.Reserve();
                    lock.unlock();
                    if (piece % 7 == 0) {
                        std::this_thread::yield();
                    }
                    place.Complete([&released, piece] noexcept { released.push_back(piece); });
                }
            });
        }
    }
    std::vector<std::size_t> expected(Pieces);
    std::ranges::iota(expected, std::size_t { 0 });
    EXPECT_TRUE(std::ranges::equal(released, expected));
}
