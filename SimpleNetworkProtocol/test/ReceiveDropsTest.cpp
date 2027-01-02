#include "ReceiveDrops.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "ConnectionAddr.hpp"
#include "Socket.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

namespace {
    constexpr ReceiveDrops::clock::time_point Begin { 100s };
} // namespace

TEST(ReceiveDropsTest, LogsWhatWasAddedNotTooOften)
{
    ReceiveDrops drops;
    drops.Note(0, 0);
    drops.Note(1, 0);
    EXPECT_EQ(drops.Take(Begin), std::nullopt) << "nothing was dropped";

    drops.Note(0, 3);
    drops.Note(1, 4);
    EXPECT_TRUE(drops.Take(Begin).value_or("").contains("dropped 7 received packets"));

    drops.Note(0, 3);
    drops.Note(1, 9);
    EXPECT_EQ(drops.Take(Begin + ReceiveDrops::LogInterval - 1ms), std::nullopt) << "too early";
    drops.Note(0, 5);
    const std::string later = drops.Take(Begin + ReceiveDrops::LogInterval).value_or("");
    EXPECT_TRUE(later.contains("dropped 7 received packets")) << later;
    EXPECT_EQ(drops.Take(Begin + 1h), std::nullopt) << "no new ones";
}

TEST(ReceiveDropsTest, CounterBeginsAgain)
{
    ReceiveDrops drops;
    drops.Note(0, std::numeric_limits<std::uint32_t>::max());
    EXPECT_NE(drops.Take(Begin), std::nullopt);
    drops.Note(0, 1);
    const std::string line = drops.Take(Begin + 1h).value_or("");
    EXPECT_TRUE(line.contains("dropped 2 received packets")) << line;
}

TEST(ReceiveDropsTest, LooksOnceInAWhile)
{
    ReceiveDrops drops;
    EXPECT_TRUE(drops.IsDue(Begin));
    EXPECT_FALSE(drops.IsDue(Begin + ReceiveDrops::CheckInterval - 1ms));
    EXPECT_TRUE(drops.IsDue(Begin + ReceiveDrops::CheckInterval));
}

#ifdef __linux__

// Each datagram that was sent is received or counted.
TEST(ReceiveDropsTest, SocketCountsWhatDidNotFit)
{
    constexpr int SmallBuffer = 64 * 1024;
    constexpr std::size_t Sent = 500;
    Socket source(ConnectionAddr("127.0.0.1", 25710), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket target(ConnectionAddr("127.0.0.1", 25711), FastTransport::Test::WireSize(), SmallBuffer);
    source.Init();
    target.Init();
    EXPECT_EQ(target.GetDroppedPackets(), 0);

    std::vector<std::byte> data(FastTransport::Test::WireSize());
    for (std::size_t i = 0; i < Sent; i++) {
        ASSERT_EQ(source.SendTo(data, ConnectionAddr("127.0.0.1", 25711)), static_cast<int>(data.size()));
    }

    std::size_t received = 0;
    ConnectionAddr address;
    while (target.RecvFrom(data, address) > 0) {
        received++;
    }
    EXPECT_GT(received, 0);
    EXPECT_LT(received, Sent);
    EXPECT_EQ(target.GetDroppedPackets(), Sent - received);
}

// The queue has no free packets, so it takes nothing from its socket.
TEST(ReceiveDropsTest, QueueLogsThem)
{
    constexpr int QueueSize = 1000;
    UDPQueue queue(ConnectionAddr("127.0.0.1", 25712), FastTransport::Test::PayloadSize(), 1, QueueSize, QueueSize);
    queue.CheckDrops(Begin); // as before Init in a program: there are no sockets yet
    queue.Init();
    Socket source(ConnectionAddr("127.0.0.1", 25713), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    source.Init();

    testing::internal::CaptureStdout();
    queue.CheckDrops(Begin);
    EXPECT_FALSE(testing::internal::GetCapturedStdout().contains("dropped")) << "nothing was sent yet";

    // The kernel takes twice the size of the buffer, for its own bookkeeping.
    const std::vector<std::byte> data(FastTransport::Test::WireSize());
    for (std::size_t bytes = 0; bytes < 3UL * Socket::DefaultBufferSize; bytes += data.size()) {
        ASSERT_GT(source.SendTo(data, ConnectionAddr("127.0.0.1", 25712)), 0);
    }

    testing::internal::CaptureStdout();
    queue.CheckDrops(Begin + ReceiveDrops::CheckInterval);
    const std::string output = testing::internal::GetCapturedStdout();
    EXPECT_TRUE(output.contains("because the receive buffer of a socket was full")) << output;
}

#endif

} // namespace FastTransport::Protocol
