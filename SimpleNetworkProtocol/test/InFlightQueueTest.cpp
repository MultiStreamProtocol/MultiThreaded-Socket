#include "InFlightQueue.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <deque>
#include <iterator>
#include <memory>
#include <random>
#include <set>
#include <span>
#include <thread>
#include <utility>
#include <vector>

#include "ConnectionContext.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "Packet.hpp"
#include "PacketNumber.hpp"

namespace {

using namespace std::chrono_literals;
using FastTransport::Protocol::ConnectionContext;
using FastTransport::Protocol::InFlightQueue;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::OutgoingPacket;
using FastTransport::Protocol::Packet;
using FastTransport::Protocol::PacketNumber;
using FastTransport::Protocol::SeqNumberType;
using Clock = std::chrono::steady_clock;
using Numbers = std::vector<SeqNumberType>;

OutgoingPacket MakePacket(SeqNumberType number, bool needAck)
{
    auto packet = std::make_unique<Packet>(1500);
    packet->SetSeqNumber(number);
    return { std::move(packet), needAck };
}

// NOLINTNEXTLINE(readability-identifier-length)
OutgoingPacket::List MakePackets(SeqNumberType first, SeqNumberType last)
{
    OutgoingPacket::List packets;
    for (SeqNumberType number = first; number <= last; ++number) {
        packets.push_back(MakePacket(number, true));
    }
    return packets;
}

Numbers GetNumbers(const IPacket::List& packets)
{
    Numbers numbers;
    for (const auto& packet : packets) {
        numbers.push_back(packet->GetSeqNumber());
    }
    std::ranges::sort(numbers);
    return numbers;
}

class InFlightQueueTest : public testing::Test {
protected:
    InFlightQueueTest() = default;
    explicit InFlightQueueTest(PacketNumber first)
        : queue(std::make_shared<ConnectionContext>(), first)
    {
    }

    // The packets leave; they come back later (Return).
    OutgoingPacket::List Send(OutgoingPacket::List&& packets) { return SendBefore(0s, std::move(packets)); }
    OutgoingPacket::List SendBefore(Clock::duration age, OutgoingPacket::List&& packets)
    {
        queue.OnSend(packets);
        for (auto& packet : packets) {
            packet.SetSendTime(Clock::now() - age);
        }
        return std::move(packets);
    }
    // Returns those that are free at once.
    Numbers Return(OutgoingPacket::List&& packets) { return GetNumbers(queue.AddQueue(std::move(packets)).second); }
    Numbers Ack(Numbers numbers)
    {
        queue.AddAcks(numbers);
        return GetNumbers(queue.ProcessAcks());
    }
    Numbers AckAllUpTo(SeqNumberType last)
    {
        queue.SetLastAck(last);
        return GetNumbers(queue.ProcessAcks());
    }

    InFlightQueue queue { std::make_shared<ConnectionContext>() }; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

// The first packet is the third one before 2^32.
class InFlightQueueOverflowTest : public InFlightQueueTest {
protected:
    InFlightQueueOverflowTest()
        : InFlightQueueTest((PacketNumber { 1 } << 32U) - 3)
    {
    }
};

} // namespace

TEST_F(InFlightQueueOverflowTest, AcknowledgedPacketsAreFree)
{
    OutgoingPacket::List packets;
    for (const SeqNumberType number : Numbers { 0xFFFFFFFDU, 0xFFFFFFFEU, 0xFFFFFFFFU, 0, 1, 2 }) {
        packets.push_back(MakePacket(number, true));
    }
    EXPECT_EQ(Return(Send(std::move(packets))), Numbers {});
    EXPECT_EQ(AckAllUpTo(0xFFFFFFF0U), Numbers {}) << "late";
    EXPECT_EQ(Ack({ 0xFFFFFFF0U, 5 }), Numbers {}) << "late, and not sent";
    EXPECT_EQ(Ack({ 0xFFFFFFFEU, 1 }), (Numbers { 1, 0xFFFFFFFEU }));
    EXPECT_EQ(AckAllUpTo(0), (Numbers { 0, 0xFFFFFFFDU, 0xFFFFFFFFU }));
    EXPECT_EQ(AckAllUpTo(0xFFFFFFFEU), Numbers {}) << "late";
    EXPECT_EQ(Ack({ 0xFFFFFFFFU }), Numbers {}) << "late";
    EXPECT_EQ(AckAllUpTo(2), Numbers { 2 });
    EXPECT_TRUE(queue.GetAllPackets().empty());
}

TEST_F(InFlightQueueTest, AcknowledgedPacketsAreFree)
{
    EXPECT_EQ(Return(Send(MakePackets(1, 6))), Numbers {});
    EXPECT_EQ(Ack({ 5, 3 }), (Numbers { 3, 5 }));
    EXPECT_EQ(Ack({ 5 }), Numbers {}) << "told twice";
    EXPECT_EQ(AckAllUpTo(4), (Numbers { 1, 2, 4 }));
    EXPECT_EQ(GetNumbers(queue.GetAllPackets()), Numbers { 6 });
    EXPECT_EQ(GetNumbers(queue.GetAllPackets()), Numbers {});
}

// The answer may be faster than the thread that sent the packet.
TEST_F(InFlightQueueTest, AckBeforeThePacketIsBack)
{
    auto packets = Send(MakePackets(1, 4));
    EXPECT_EQ(Ack({ 3 }), Numbers {});
    EXPECT_EQ(AckAllUpTo(1), Numbers {});
    EXPECT_EQ(Return(std::move(packets)), (Numbers { 1, 3 }));
    EXPECT_EQ(Ack({ 2, 4 }), (Numbers { 2, 4 }));
}

TEST_F(InFlightQueueTest, ServicePacketsAreFreeAtOnce)
{
    OutgoingPacket::List packets;
    packets.push_back(MakePacket(7000, false));
    const auto [service, data] = queue.AddQueue(std::move(packets));
    EXPECT_EQ(GetNumbers(service), Numbers { 7000 });
    EXPECT_TRUE(data.empty());
}

// The first one comes after all, while the second is still to be sent.
TEST_F(InFlightQueueTest, AckOfALostPacketFreesItsRepetition)
{
    EXPECT_EQ(Return(SendBefore(10s, MakePackets(1, 1))), Numbers {});
    EXPECT_EQ(Return(Send(MakePackets(2, 2))), Numbers {});
    EXPECT_EQ(Ack({ 2 }), Numbers { 2 });
    auto lost = queue.CheckTimeouts().lost;
    ASSERT_EQ(lost.size(), 1U);
    EXPECT_TRUE(queue.CheckTimeouts().lost.empty());
    EXPECT_EQ(Ack({ 1 }), Numbers {});
    EXPECT_EQ(Return(Send(std::move(lost))), Numbers { 1 });
}

// A repeated packet that got lost too held up all after it for one more round trip.
TEST_F(InFlightQueueTest, RepeatedPacketGoesTwice)
{
    // Over a round trip of 100 ms.
    EXPECT_EQ(Return(SendBefore(10s, MakePackets(1, 1))), Numbers {});
    EXPECT_EQ(Return(SendBefore(100ms, MakePackets(2, 2))), Numbers {});
    EXPECT_EQ(Ack({ 2 }), Numbers { 2 });
    auto first = queue.CheckTimeouts();
    ASSERT_EQ(first.lost.size(), 1U);
    EXPECT_TRUE(first.copies.empty());
    EXPECT_EQ(Return(SendBefore(5ms, std::move(first.lost))), Numbers {});

    auto second = queue.CheckTimeouts();
    EXPECT_TRUE(second.lost.empty()) << "nobody knows that yet";
    ASSERT_EQ(second.copies.size(), 1U);
    EXPECT_EQ(Return(SendBefore(5ms, std::move(second.copies))), Numbers {});
    EXPECT_TRUE(queue.CheckTimeouts().copies.empty()) << "one copy is enough";
    EXPECT_EQ(Ack({ 1 }), Numbers { 1 });
}

// A small request or answer waited for a round trip and a half more if one packet got lost.
TEST_F(InFlightQueueTest, FewPacketsGoTwice)
{
    // A round trip of 100 ms.
    EXPECT_EQ(Return(SendBefore(100ms, MakePackets(1, 1))), Numbers {});
    EXPECT_EQ(Ack({ 1 }), Numbers { 1 });

    ASSERT_GT(queue.GetNumberPacketToSend(), 3U) << "there was no more to send";
    EXPECT_EQ(Return(SendBefore(5ms, MakePackets(2, 4))), Numbers {});
    auto copies = queue.CheckTimeouts();
    EXPECT_TRUE(copies.lost.empty());
    ASSERT_EQ(copies.copies.size(), 3U);
    EXPECT_EQ(Return(SendBefore(5ms, std::move(copies.copies))), Numbers {});
    EXPECT_TRUE(queue.CheckTimeouts().copies.empty()) << "one copy is enough";
    EXPECT_EQ(Ack({ 2, 3, 4 }), (Numbers { 2, 3, 4 }));

    ASSERT_GT(queue.GetNumberPacketToSend(), 0U);
    EXPECT_EQ(Return(SendBefore(5ms, MakePackets(5, 5 + InFlightQueue::FewPackets))), Numbers {});
    EXPECT_TRUE(queue.CheckTimeouts().copies.empty()) << "many packets";
}

// Many requests for the blocks of a file are on their way at once, and one that got lost held up all after it.
TEST_F(InFlightQueueTest, SmallPacketsGoTwiceHoweverMany)
{
    // A round trip of 100 ms.
    EXPECT_EQ(Return(SendBefore(100ms, MakePackets(1, 1))), Numbers {});
    EXPECT_EQ(Ack({ 1 }), Numbers { 1 });

    constexpr SeqNumberType Together = 8;
    constexpr SeqNumberType Many = 2 * InFlightQueue::FewPackets;
    for (SeqNumberType first = 2; first < 2 + Many; first += Together) {
        auto packets = MakePackets(first, first + Together - 1);
        for (auto& packet : packets) {
            packet.GetPacket()->SetPayloadSize(InFlightQueue::SmallPayload);
        }
        while (queue.GetNumberPacketToSend() <= Together) {
            // There is no more to send than may go now.
            std::this_thread::yield();
        }
        EXPECT_EQ(Return(SendBefore(5ms, std::move(packets))), Numbers {});
    }
    auto copies = queue.CheckTimeouts();
    EXPECT_TRUE(copies.lost.empty());
    ASSERT_EQ(copies.copies.size(), Many);
    EXPECT_EQ(Return(SendBefore(5ms, std::move(copies.copies))), Numbers {});
    EXPECT_TRUE(queue.CheckTimeouts().copies.empty()) << "one copy is enough";
}

// There a lost packet is known soon.
TEST_F(InFlightQueueTest, NoCopiesOnAShortLink)
{
    EXPECT_EQ(Return(SendBefore(10s, MakePackets(1, 1))), Numbers {});
    EXPECT_EQ(Return(SendBefore(1ms, MakePackets(2, 2))), Numbers {});
    EXPECT_EQ(Ack({ 2 }), Numbers { 2 });
    auto first = queue.CheckTimeouts();
    ASSERT_EQ(first.lost.size(), 1U);
    EXPECT_EQ(Return(SendBefore(4ms, std::move(first.lost))), Numbers {});
    EXPECT_TRUE(queue.CheckTimeouts().copies.empty());
}

// Each look for lost packets went through all on their way: on a fast and long link that took
// most of the send thread's time.
TEST_F(InFlightQueueTest, ManyPacketsOnTheirWayCostNoTime)
{
    constexpr SeqNumberType Many = 100000;
    constexpr int Looks = 200;
    auto packets = Send(MakePackets(1, Many));
    const auto begin = Clock::now();
    EXPECT_EQ(Return(std::move(packets)), Numbers {});
    const auto added = Clock::now();
    for (int i = 0; i < Looks; ++i) {
        (void)queue.CheckTimeouts();
    }
    EXPECT_LT(Clock::now() - added, added - begin) << "less than to add each of them once";
}

// A copy comes back with the time of the first one, after packets that left later.
TEST_F(InFlightQueueTest, LostWithItsCopy)
{
    // A round trip of 100 ms.
    EXPECT_EQ(Return(SendBefore(100ms, MakePackets(1, 1))), Numbers {});
    EXPECT_EQ(Ack({ 1 }), Numbers { 1 });
    auto small = MakePackets(2, 2);
    small.front().GetPacket()->SetPayloadSize(InFlightQueue::SmallPayload);
    ASSERT_GT(queue.GetNumberPacketToSend(), 1U) << "there was no more to send";
    EXPECT_EQ(Return(SendBefore(50ms, std::move(small))), Numbers {});
    constexpr SeqNumberType Last = 3 + (2 * InFlightQueue::FewPackets);
    EXPECT_EQ(Return(Send(MakePackets(3, Last))), Numbers {});
    auto copies = queue.CheckTimeouts();
    EXPECT_TRUE(copies.lost.empty());
    ASSERT_EQ(copies.copies.size(), 1U);
    EXPECT_EQ(Return(Send(std::move(copies.copies))), Numbers {});

    EXPECT_EQ(Ack({ Last }), Numbers { Last }) << "it left later and was fast";
    auto repeated = queue.CheckTimeouts();
    ASSERT_EQ(repeated.lost.size(), 1U);
    EXPECT_EQ(repeated.lost.front().GetPacket()->GetSeqNumber(), 2U);
    EXPECT_TRUE(repeated.copies.empty());
    EXPECT_EQ(Return(Send(std::move(repeated.lost))), Numbers {});
    EXPECT_TRUE(queue.CheckTimeouts().lost.empty()) << "only once";
}

// Numbers nobody has sent: they must not take memory, nor count later.
TEST_F(InFlightQueueTest, AcksOfPacketsNotSentAreIgnored)
{
    EXPECT_EQ(Ack({ 1, 3, 4000000000U }), Numbers {});
    EXPECT_EQ(Return(Send(MakePackets(1, 3))), Numbers {});
    EXPECT_EQ(Ack({ 0, 4000000000U }), Numbers {});
    EXPECT_EQ(Ack({ 1, 2, 3 }), (Numbers { 1, 2, 3 }));
}

// Each packet leaves the queue once, and only if it was acknowledged or is lost.
TEST_F(InFlightQueueTest, NoPacketIsLostOrFreedTooEarly)
{
    std::mt19937 random(7 + testing::UnitTest::GetInstance()->random_seed()); // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed)
    constexpr SeqNumberType Count = 60000;
    std::set<SeqNumberType> waiting; // sent and not acknowledged
    std::set<SeqNumberType> acked;
    std::set<SeqNumberType> freed;
    std::deque<OutgoingPacket::List> inUdp;
    SeqNumberType sent = 0;
    const auto free = [&](const Numbers& numbers) {
        for (const auto number : numbers) {
            ASSERT_TRUE(acked.contains(number)) << number;
            ASSERT_TRUE(freed.insert(number).second) << number;
        }
    };
    const auto acknowledge = [&](SeqNumberType number) {
        waiting.erase(number);
        acked.insert(number);
    };
    while (freed.size() < Count) {
        if (const auto count = std::min<SeqNumberType>(Count - sent, random() % 400); count > 0 && waiting.size() < 5000) {
            for (SeqNumberType number = sent + 1; number <= sent + count; ++number) {
                waiting.insert(number);
            }
            // Some are old, so they are lost when a later one arrives.
            inUdp.push_back(SendBefore(random() % 4 == 0 ? 10s : 0s, MakePackets(sent + 1, sent + count)));
            sent += count;
        }
        if (!inUdp.empty() && random() % 3 != 0) {
            free(Return(std::move(inUdp.front())));
            inUdp.pop_front();
        }
        Numbers acks;
        std::ranges::copy_if(waiting, std::back_inserter(acks), [&](SeqNumberType /*number*/) { return random() % 8 == 0; });
        std::ranges::for_each(acks, acknowledge);
        if (sent == Count && waiting.size() < 100) {
            const Numbers rest(waiting.begin(), waiting.end());
            std::ranges::for_each(rest, acknowledge);
        }
        std::ranges::shuffle(acks, random);
        queue.SetLastAck(waiting.empty() ? sent : *waiting.begin() - 1);
        free(Ack(std::move(acks)));
        auto repeated = queue.CheckTimeouts();
        repeated.lost.splice(std::move(repeated.copies));
        if (!repeated.lost.empty()) {
            inUdp.push_back(Send(std::move(repeated.lost)));
        }
        ASSERT_FALSE(HasFatalFailure());
    }
    EXPECT_TRUE(queue.GetAllPackets().empty());
}
