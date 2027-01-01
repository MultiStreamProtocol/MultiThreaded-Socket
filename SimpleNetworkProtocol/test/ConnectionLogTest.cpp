#include "ConnectionLog.hpp"
#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <optional>
#include <string>

#include "ConnectionContext.hpp"
#include "SpeedController.hpp"
#include "Statistics.hpp"

namespace {

using namespace std::chrono_literals;
using FastTransport::Protocol::ConnectionContext;
using FastTransport::Protocol::ConnectionLog;
using FastTransport::Protocol::SpeedController;
using FastTransport::Protocol::Statistics;
using Wait = ConnectionLog::Wait;

} // namespace

TEST(ConnectionLogTest, TellsWhatTheSenderWaitedFor)
{
    ConnectionLog log;
    Statistics statistics;
    const SpeedController controller(std::make_shared<ConnectionContext>());
    // The time before the first line does not count.
    const auto begin = ConnectionLog::clock::now() + 1s;
    EXPECT_EQ(log.Take(statistics, controller, 0, begin), "") << "nothing happened";

    log.Note(Wait::ReceiveWindow, begin);
    log.Note(Wait::Pace, begin + 6s);
    log.Note(Wait::Data, begin + 9s);
    statistics.AddSendPackets(1000);
    statistics.AddLostPackets(20);
    statistics.AddReceivedBytes(1300);
    EXPECT_FALSE(log.IsDue(10s, begin + 9s));
    EXPECT_TRUE(log.IsDue(10s, begin + 10s));
    const std::string line = log.Take(statistics, controller, 7, begin + 10s);
    EXPECT_NE(line.find("sent 100 packets/s, lost 2.0 %"), std::string::npos) << line;
    EXPECT_NE(line.find("data 10 %, free packets 0 %, receive window 60 %, send window 0 %, pace 30 %"), std::string::npos) << line;
    EXPECT_NE(line.find(" 1300 new bytes,"), std::string::npos) << line;
    EXPECT_NE(line.find("7 out of order"), std::string::npos) << line;

    statistics.AddSendPackets(50);
    const std::string next = log.Take(statistics, controller, 0, begin + 20s);
    EXPECT_NE(next.find("sent 5 packets/s, lost 0.0 %"), std::string::npos) << "only what is new: " << next;
    EXPECT_NE(next.find(" 0 new bytes,"), std::string::npos) << next;
    EXPECT_NE(next.find("data 100 %"), std::string::npos) << "it still waits: " << next;
}

TEST(ConnectionLogTest, Interval)
{
    EXPECT_EQ(ConnectionLog::ParseInterval("10s"), 10s);
    for (const char* const bad : { "", "s", "10", "0s", "-1s", "10m", "10ss", "86401s" }) {
        EXPECT_EQ(ConnectionLog::ParseInterval(bad), std::nullopt) << bad;
    }
}
