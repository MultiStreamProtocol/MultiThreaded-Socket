#include "SendSignal.hpp"

#include <chrono>
#include <gtest/gtest.h>
#include <stop_token>
#include <thread>

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

namespace {
    // Longer than any computer runs: the clock counts from its start, and the first acknowledgement
    // waited on one that had just started.
    constexpr auto Never = std::chrono::years(100);
    constexpr auto Long = 10s;

    // Takes the reason of the first step, and sends the first acknowledgement.
    void SendFirstAck(SendSignal& signal)
    {
        ASSERT_TRUE(signal.Wait({}, Long));
        signal.NotifyAck();
        ASSERT_TRUE(signal.Wait({}, Long));
    }
} // namespace

TEST(SendSignalTest, TheFirstAckIsSentAtOnce)
{
    SendSignal signal(Never);
    SendFirstAck(signal);
}

TEST(SendSignalTest, TheNextAckWaitsForTheInterval)
{
    SendSignal signal(Never);
    SendFirstAck(signal);
    signal.NotifyAck();
    EXPECT_FALSE(signal.Wait({}, 20ms));
}

TEST(SendSignalTest, TheIntervalEndsTheWaitForAnAck)
{
    constexpr auto Interval = 50ms;
    SendSignal signal(Interval);
    const auto start = SendSignal::clock::now();
    SendFirstAck(signal);
    signal.NotifyAck();
    EXPECT_TRUE(signal.Wait({}, Long));
    EXPECT_GE(SendSignal::clock::now() - start, Interval);
}

// The send thread already waits when the acknowledgement comes.
TEST(SendSignalTest, AnAckAfterTheIntervalWakes)
{
    SendSignal signal(1ms);
    SendFirstAck(signal);
    const std::jthread receiver([&signal] {
        std::this_thread::sleep_for(20ms);
        signal.NotifyAck();
    });
    EXPECT_TRUE(signal.Wait({}, Long));
}

// Requests and data must not wait for the interval of the acknowledgements.
TEST(SendSignalTest, PacketsDoNotWaitForTheInterval)
{
    SendSignal signal(Never);
    SendFirstAck(signal);
    const std::jthread sender([&signal] {
        signal.NotifyAck();
        std::this_thread::sleep_for(20ms);
        signal.Notify();
    });
    EXPECT_TRUE(signal.Wait({}, Long));
}

TEST(SendSignalTest, StopEndsTheWait)
{
    SendSignal signal(Never);
    SendFirstAck(signal);
    const std::stop_source stop;
    const std::jthread stopper([stop] mutable { stop.request_stop(); });
    const auto start = SendSignal::clock::now();
    EXPECT_FALSE(signal.Wait(stop.get_token(), Never));
    EXPECT_LT(SendSignal::clock::now() - start, Long);
}

} // namespace FastTransport::Protocol
