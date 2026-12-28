#include "SendErrors.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <set>
#include <stop_token>
#include <thread>
#include <utility>

#include "ConnectionAddr.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

namespace {
    constexpr auto TestTimeout = 10s;

    // `count` packets for each of the two, in turn.
    OutgoingPacket::List MakePackets(std::size_t count, const ConnectionAddr& first, const ConnectionAddr& second)
    {
        OutgoingPacket::List result;
        IPacket::List packets = FastTransport::Test::CreateBuffers(count * 2);
        bool isFirst = true;
        for (auto& packet : packets) {
            packet->SetAddr(isFirst ? first : second);
            isFirst = !isFirst;
            result.push_back({ std::move(packet), false });
        }
        return result;
    }

    std::set<const IPacket*> GetPackets(const OutgoingPacket::List& packets)
    {
        std::set<const IPacket*> result;
        for (const auto& packet : packets) {
            result.insert(packet.GetPacket().get());
        }
        return result;
    }

    // Sends the packets and waits until the queue has given all of them back.
    OutgoingPacket::List SendAll(UDPQueue& queue, OutgoingPacket::List&& packets)
    {
        const std::stop_source stop;
        const std::size_t count = packets.size();
        const auto end = std::chrono::steady_clock::now() + TestTimeout;
        OutgoingPacket::List sent = queue.Send(stop.get_token(), std::move(packets));
        while (sent.size() < count && std::chrono::steady_clock::now() < end) {
            std::this_thread::sleep_for(1ms);
            sent.splice(queue.Send(stop.get_token(), OutgoingPacket::List()));
        }
        return sent;
    }

    std::size_t Receive(UDPQueue& queue, std::size_t count)
    {
        const std::stop_source stop;
        const auto end = std::chrono::steady_clock::now() + TestTimeout;
        std::size_t received = 0;
        while (received < count && std::chrono::steady_clock::now() < end) {
            received += queue.Recv(stop.get_token(), IPacket::List()).size();
        }
        return received;
    }
} // namespace

// An error of sendmmsg used to end the process.
TEST(SendErrorsTest, RefusedPacketsComeBack)
{
    constexpr std::size_t PacketNumber = 200;
    constexpr int QueueSize = 1000;
    // Enough for both batches: each message needs UDPMaxSegments of them.
    constexpr std::size_t Buffers = 2000;

    UDPQueue receiver(ConnectionAddr("127.0.0.1", 25900), FastTransport::Test::PayloadSize(), 1, QueueSize, QueueSize);
    UDPQueue sender(ConnectionAddr("127.0.0.1", 25800), FastTransport::Test::PayloadSize(), 1, QueueSize, QueueSize);
    receiver.Init();
    sender.Init();
    // Before anything is sent, so that the socket's own buffer does not fill up.
    const std::stop_source stop;
    EXPECT_TRUE(receiver.Recv(stop.get_token(), FastTransport::Test::CreateBuffers(Buffers)).empty());

    // A broadcast address, and the socket has no SO_BROADCAST.
    const ConnectionAddr refused("127.255.255.255", 25900);
    const ConnectionAddr good("127.0.0.1", 25900);

    OutgoingPacket::List packets = MakePackets(PacketNumber, refused, good);
    const auto before = GetPackets(packets);
    ASSERT_EQ(before.size(), 2 * PacketNumber);
    const OutgoingPacket::List sent = SendAll(sender, std::move(packets));
    EXPECT_EQ(sent.size(), 2 * PacketNumber);
    EXPECT_EQ(GetPackets(sent), before);
    EXPECT_EQ(Receive(receiver, PacketNumber), PacketNumber);

    EXPECT_EQ(SendAll(sender, MakePackets(PacketNumber / 2, good, good)).size(), PacketNumber);
    EXPECT_EQ(Receive(receiver, PacketNumber), PacketNumber);
}

TEST(SendErrorsTest, LogsOnlyTheBeginAndTheEnd)
{
    SendErrors errors;
    const SendErrors::clock::time_point begin { 100s };
    EXPECT_FALSE(errors.OnSent(begin)) << "nothing has failed";

    EXPECT_TRUE(errors.OnError(begin));
    for (int i = 1; i <= 10; ++i) {
        EXPECT_FALSE(errors.OnError(begin + (i * 1s)));
    }

    const auto last = begin + 10s;
    EXPECT_FALSE(errors.OnSent(last + SendErrors::Calm - 1ms)) << "too early";
    EXPECT_TRUE(errors.OnSent(last + SendErrors::Calm));
    EXPECT_FALSE(errors.OnSent(last + SendErrors::Calm + 1s));

    EXPECT_TRUE(errors.OnError(last + 1min)) << "it begins again";
}

} // namespace FastTransport::Protocol
