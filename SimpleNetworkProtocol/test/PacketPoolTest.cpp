#include <array>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <functional>
#include <gtest/gtest.h>
#include <memory>
#include <span>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>

#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "HeaderTypes.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "MessageWriter.hpp"
#include "OutgoingPacket.hpp"
#include "Packet.hpp"
#include "PacketNumber.hpp"
#include "PacketPools.hpp"
#include "PayloadSize.hpp"
#include "RecvQueue.hpp"
#include "RecvQueueStatus.hpp"
#include "SendQueue.hpp"
#include "TestPacketSize.hpp"
#include "TestTime.hpp"
#include "UDPQueue.hpp"
#include <cstdint>
#include <vector>

using namespace std::chrono_literals;

namespace FastTransport::Protocol {

namespace {

    bool WaitUntil(std::chrono::seconds patience, const std::function<bool()>& condition)
    {
        const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(patience);
        while (!condition()) {
            if (std::chrono::steady_clock::now() > deadline) {
                return false;
            }
            std::this_thread::sleep_for(5ms);
        }
        return true;
    }

} // namespace

// Packets are created at start and destroyed at the end, never in between.
TEST(PacketPoolTest, AcceptCreatesNoPackets)
{
    FastTransportContext server(ConnectionAddr("127.0.0.1", 24100), FastTransport::Test::PayloadSize());
    FastTransportContext client(ConnectionAddr("127.0.0.1", 24200), FastTransport::Test::PayloadSize());
    const auto created = Packet::GetCreatedCount();
    const auto destroyed = Packet::GetDestroyedCount();

    const IConnection::Ptr connection = client.Connect(ConnectionAddr("127.0.0.1", 24100));
    const std::stop_source stop;
    const IConnection::Ptr accepted = server.Accept(stop.get_token());
    ASSERT_NE(accepted, nullptr);
    ASSERT_TRUE(WaitUntil(10s, [&] { return connection->IsConnected(); }));

    EXPECT_EQ(Packet::GetCreatedCount(), created);
    EXPECT_EQ(Packet::GetDestroyedCount(), destroyed);
}

// It was 870 MB, for one connection.
TEST(PacketPoolTest, ProcessWithOneConnectionStaysSmall)
{
    const auto before = Packet::GetCreatedCount();
    const PacketPools pools(FastTransport::Test::PayloadSize());
    const FastTransportContext context(ConnectionAddr("127.0.0.1", 24300), FastTransport::Test::PayloadSize());
    // Some of the packets may be created by the threads of the context.
    std::this_thread::sleep_for(200ms);

    const std::size_t packetBytes = sizeof(Packet) + HeaderSize + FastTransport::Test::PayloadSize();
    constexpr std::size_t Limit = 150UL * 1024 * 1024;
    EXPECT_LT((Packet::GetCreatedCount() - before) * packetBytes, Limit);
}

// An application that does not read keeps the received packets. The connection
// must still take in acknowledgements: the application may wait for them before
// it reads on.
TEST(PacketPoolTest, UnreadDataDoesNotStopAcknowledgements)
{
    constexpr std::size_t Unread = 60000; // more than the receiver has
    constexpr std::size_t Given = 2000;
    FastTransportContext receiver(ConnectionAddr("127.0.0.1", 24500), FastTransport::Test::PayloadSize());
    FastTransportContext sender(ConnectionAddr("127.0.0.1", 24600), FastTransport::Test::PayloadSize());
    const IConnection::Ptr out = sender.Connect(ConnectionAddr("127.0.0.1", 24500));
    const std::stop_source stop;
    const IConnection::Ptr input = receiver.Accept(stop.get_token());
    ASSERT_NE(input, nullptr);
    input->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(Given));

    std::size_t number = 0;
    IPacket::List data = FastTransport::Test::CreateBuffers(Unread);
    for (auto& packet : data) {
        packet->SetPayload(std::as_bytes(std::span(&number, 1)));
        ++number;
    }
    out->Send(std::move(data));
    std::this_thread::sleep_for(3s);

    // Sent, delivered and acknowledged: the packets come back.
    constexpr std::size_t Replies = 100;
    IPacket::List replies = FastTransport::Test::CreateBuffers(Replies);
    for (auto& packet : replies) {
        packet->SetPayload(std::as_bytes(std::span(&number, 1)));
    }
    input->Send(std::move(replies));
    std::size_t acknowledged = 0;
    EXPECT_TRUE(WaitUntil(10s, [&] {
        acknowledged += input->TryGetFreeSendPackets().size();
        return acknowledged == Replies;
    })) << acknowledged;

    // Nothing was lost.
    std::size_t next = 0;
    IPacket::List packets;
    EXPECT_TRUE(WaitUntil(40s, [&] {
        std::stop_source enough;
        const std::jthread timer([&enough](const std::stop_token& done) {
            for (int i = 0; i < 100 && !done.stop_requested(); ++i) {
                std::this_thread::sleep_for(10ms);
            }
            enough.request_stop();
        });
        packets = input->Recv(enough.get_token(), std::move(packets));
        for (auto& packet : packets) {
            std::size_t value = 0;
            std::memcpy(&value, packet->GetPayload().data(), sizeof(value));
            EXPECT_EQ(value, next);
            ++next;
        }
        return next >= Unread || testing::Test::HasFailure();
    })) << next;
    EXPECT_EQ(next, Unread);
}

// The sender keeps to the window. Past it, it sends one packet only, in case the
// announcement of a larger window was lost.
TEST(PacketPoolTest, SenderKeepsToTheWindow)
{
    SendQueue queue;
    queue.SendPackets(FastTransport::Test::CreateBuffers(InitialWindow + 100), true);
    EXPECT_EQ(queue.GetPacketsToSend(10000).size(), InitialWindow);
    EXPECT_EQ(queue.GetPacketsToSend(10000).size(), 0U);
    queue.SetWindowEnd(1 + InitialWindow + 10);
    queue.SetWindowEnd(1 + InitialWindow + 5); // sent earlier, arrived later
    EXPECT_EQ(queue.GetPacketsToSend(10000).size(), 10U);
    EXPECT_EQ(queue.GetPacketsToSend(10000).size(), 0U);
    std::this_thread::sleep_for(150ms);
    EXPECT_EQ(queue.GetPacketsToSend(10000).size(), 1U);
    std::this_thread::sleep_for(150ms);
    EXPECT_EQ(queue.GetPacketsToSend(10000).size(), 0U);
}

namespace {

    // A message whose packets carry its number.
    IPacket::List MakeMessage(std::size_t packets, unsigned char number)
    {
        auto message = FastTransport::Test::CreateBuffers(packets);
        for (auto& packet : message) {
            packet->SetPayload(std::array { std::byte { number } });
        }
        return message;
    }

    // The messages the packets belong to, as the receiver will put them in order.
    std::string Order(OutgoingPacket::List packets, SeqNumberType& last)
    {
        std::string order;
        for (auto& packet : packets) {
            EXPECT_EQ(packet.GetPacket()->GetSeqNumber(), ++last);
            order += static_cast<char>(packet.GetPacket()->GetPayload().front());
        }
        return order;
    }

} // namespace

TEST(PacketPoolTest, UrgentMessagesGoAheadOfWhatWaits)
{
    SendQueue queue;
    SeqNumberType last = 0;
    queue.SendPackets(MakeMessage(3, 'a'), true);
    queue.SendPackets(MakeMessage(2, 'b'), true);
    EXPECT_EQ(Order(queue.GetPacketsToSend(1), last), "a");
    queue.SendUrgentPackets(MakeMessage(2, 'x'));
    queue.SendUrgentPackets(MakeMessage(1, 'y'));
    EXPECT_EQ(Order(queue.GetPacketsToSend(3), last), "aax") << "not into the middle of a message";
    EXPECT_EQ(Order(queue.GetPacketsToSend(3), last), "xyb") << "in the order they were given";
    queue.SendUrgentPackets(MakeMessage(1, 'z'));
    EXPECT_EQ(Order(queue.GetPacketsToSend(10), last), "bz");
    EXPECT_TRUE(queue.GetPacketsToSend(10).empty());
}

TEST(PacketPoolTest, NeededMessagesGoAheadToo)
{
    const auto request = [](std::uint64_t messageId) {
        MessageWriter writer(FastTransport::Test::CreateBuffers(3));
        writer.SetId(messageId);
        const std::vector<std::byte> content(FastTransport::Test::PayloadSize() + 200); // two packets
        writer.write(content.data(), content.size());
        return writer.GetWritedPackets();
    };
    SendQueue queue;
    for (std::uint64_t messageId = 1; messageId <= 5; ++messageId) {
        queue.SendPackets(request(messageId), true);
    }
    EXPECT_EQ(queue.GetPacketsToSend(1).size(), 1U);
    // The first one is on its way, 9 was sent long ago.
    queue.Hurry(std::array<std::uint64_t, 4> { 1, 3, 5, 9 });
    queue.SendUrgentPackets(request(6U | MessageWriter::OvertakesBit));

    auto packets = queue.GetPacketsToSend(100);
    ASSERT_EQ(packets.size(), 11U);
    std::vector<std::uint64_t> order;
    std::size_t index = 0;
    for (auto& packet : packets) {
        if (index++ % 2 == 1) {
            order.push_back(MessageWriter::ReadId(*packet.GetPacket()));
        }
    }
    EXPECT_EQ(order, (std::vector<std::uint64_t> { 3U | MessageWriter::HurriedBit, 5U | MessageWriter::HurriedBit, 6U | MessageWriter::OvertakesBit, 2, 4 }));
}

TEST(PacketPoolTest, NewSessionTakesAllWaitingPackets)
{
    SendQueue queue;
    SeqNumberType last = 0;
    queue.SendPackets(MakeMessage(3, 'a'), true);
    queue.SendUrgentPackets(MakeMessage(2, 'x'));
    EXPECT_EQ(Order(queue.GetPacketsToSend(3), last), "xxa");
    IPacket::List service;
    EXPECT_EQ(queue.Reset(service).size(), 2U);
    last = 0;
    queue.SendPackets(MakeMessage(1, 'b'), true);
    queue.SendUrgentPackets(MakeMessage(1, 'y'));
    EXPECT_EQ(Order(queue.GetPacketsToSend(3), last), "yb") << "no message is begun";
}

TEST(PacketPoolTest, SenderGoesOnAfterTheOverflow)
{
    // The window ends just before 2^32 until the other side announces more.
    constexpr PacketNumber First = (PacketNumber { 1 } << 32U) - 3 - InitialWindow;
    SendQueue queue(First);
    SeqNumberType last = ToWire(First - 1);
    queue.SendPackets(MakeMessage(InitialWindow + 100, 'a'), true);
    EXPECT_EQ(Order(queue.GetPacketsToSend(10000), last).size(), InitialWindow);
    queue.SetWindowEnd(7);
    queue.SetWindowEnd(0xFFFFFFFFU); // sent earlier, arrived later
    EXPECT_EQ(Order(queue.GetPacketsToSend(10000), last).size(), 10U);
    EXPECT_EQ(last, 6U);
    EXPECT_TRUE(queue.GetPacketsToSend(10000).empty());
}

TEST(PacketPoolTest, RepeatedPacketsKeepTheirOrderAcrossTheOverflow)
{
    OutgoingPacket::List lost;
    for (const SeqNumberType number : std::array<SeqNumberType, 2> { 0, 0xFFFFFFFFU }) {
        auto packet = std::make_unique<Packet>(1400);
        packet->SetSeqNumber(number);
        lost.push_back(OutgoingPacket(std::move(packet), true));
    }
    SendQueue queue;
    queue.ReSendPackets(std::move(lost));
    std::vector<SeqNumberType> order;
    auto packets = queue.GetPacketsToSend(10);
    for (auto& packet : packets) {
        order.push_back(packet.GetPacket()->GetSeqNumber());
    }
    EXPECT_EQ(order, (std::vector<SeqNumberType> { 0xFFFFFFFFU, 0 }));
}

// It had a fixed number of slots: with small packets a fast link with loss waited for them,
// whatever memory the application gave.
TEST(PacketPoolTest, TheWindowHoldsTheMemoryOfTheNetwork)
{
    constexpr std::uint64_t Memory = PacketPools::DefaultMemory;
    for (const std::size_t payloadSize : { DefaultPayloadSize, std::size_t { 8192 }, LargestPayloadSize }) {
        const std::size_t packets = Memory / payloadSize;
        RecvQueue queue(FirstPacketNumber, RecvQueue::CountSlots(Memory, payloadSize));
        queue.AddCredit(packets);
        EXPECT_GE(queue.AnnounceWindow() - FirstPacketNumber, packets) << payloadSize;
        queue.AddCredit(10 * packets);
        EXPECT_LE((queue.AnnounceWindow() - FirstPacketNumber) * payloadSize, 2 * (Memory + payloadSize)) << payloadSize;
    }
}

// The last packet of the window has a slot of its own, also where the slots begin again.
TEST(PacketPoolTest, EachPacketOfTheWindowHasItsSlot)
{
    constexpr std::size_t Slots = 2048;
    RecvQueue queue(FirstPacketNumber, Slots);
    queue.AddCredit(10 * Slots);
    PacketNumber next = FirstPacketNumber;
    for (int round = 0; round < 3; ++round) {
        // The first one comes last.
        auto packets = FastTransport::Test::CreateBuffers(Slots);
        PacketNumber number = next + Slots;
        for (auto& packet : packets) {
            packet->SetSeqNumber(ToWire(--number));
            EXPECT_EQ(queue.AddPacket(std::move(packet)).first, RecvQueueStatus::New);
        }
        auto late = FastTransport::Test::CreateBuffers(1);
        late.front()->SetSeqNumber(ToWire(next + Slots));
        EXPECT_EQ(queue.AddPacket(std::move(late.front())).first, RecvQueueStatus::Full);
        queue.ProccessUnorderedPackets();
        next += Slots;
        EXPECT_EQ(queue.GetLastAck(), next - 1);
        IPacket::List received;
        queue.GetUserData().LockedSwap(received);
        EXPECT_EQ(received.size(), Slots);
    }
}

TEST(PacketPoolTest, ReceiverOpensTheWindowAsPacketsComeBack)
{
    RecvQueue queue;
    EXPECT_FALSE(queue.NeedsWindowUpdate());
    auto packets = FastTransport::Test::CreateBuffers(1);
    packets.front()->SetSeqNumber(1 + InitialWindow);
    EXPECT_EQ(queue.AddPacket(std::move(packets.front())).first, RecvQueueStatus::Full);
    EXPECT_TRUE(queue.NeedsWindowUpdate()) << "answers a probe";
    EXPECT_EQ(queue.AnnounceWindow(), 1 + InitialWindow);
    EXPECT_FALSE(queue.NeedsWindowUpdate());
    queue.AddCredit(2000);
    EXPECT_TRUE(queue.NeedsWindowUpdate());
    EXPECT_EQ(queue.AnnounceWindow(), 1 + InitialWindow + 2000);
}

} // namespace FastTransport::Protocol
