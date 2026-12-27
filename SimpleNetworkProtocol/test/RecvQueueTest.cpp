#include "RecvQueue.hpp"
#include <gtest/gtest.h>

#include <memory>
#include <stop_token>
#include <utility>
#include <vector>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "IRecvQueue.hpp"
#include "LockedList.hpp"
#include "Packet.hpp"
#include "PacketNumber.hpp"
#include "RecvQueueStatus.hpp"

namespace FastTransport::Protocol {
TEST(RecvQueueTest, RecvQueue)
{
    std::unique_ptr<IRecvQueue> queue = std::make_unique<RecvQueue>();

    std::vector<IPacket::Ptr> packets;
    constexpr SeqNumberType beginSeqNumber = 1;
    constexpr int PacketCount = 97;
    for (int i = 0; i < PacketCount; i++) {
        IPacket::Ptr packet(new Packet(1400));
        packet->SetSeqNumber(i + beginSeqNumber);
        packets.push_back(std::move(packet));
    }

    IPacket::List freePackets;
    for (auto& packet : packets) {
        auto [status, freePacket] = queue->AddPacket(std::move(packet));
        if (freePacket) {
            freePackets.push_back(std::move(freePacket));
        }
    }

    queue->ProccessUnorderedPackets();

    auto& userData = queue->GetUserData();
    IPacket::List result;
    if (userData.Wait(std::stop_token())) {
        userData.LockedSwap(result);
    }

    EXPECT_EQ(result.size(), PacketCount);
}

TEST(RecvQueueTest, AcksAreTakenOnce)
{
    RecvQueue queue;
    const auto receive = [&queue](SeqNumberType number) {
        IPacket::Ptr packet = std::make_unique<Packet>(1400);
        packet->SetSeqNumber(number);
        EXPECT_EQ(queue.AddPacket(std::move(packet)).first, RecvQueueStatus::New);
    };
    const auto take = [&queue] {
        const auto acks = queue.TakeSelectiveAcks();
        return std::vector<PacketNumber>(acks.begin(), acks.end());
    };

    receive(1);
    receive(3);
    EXPECT_EQ(take(), (std::vector<PacketNumber> { 1, 3 }));
    receive(2);
    EXPECT_EQ(take(), std::vector<PacketNumber> { 2 });
    EXPECT_TRUE(take().empty());
}

// All after the overflow counted as duplicates, and 0xFFFFFFFF ended the process.
TEST(RecvQueueTest, PacketsAreTakenAcrossTheOverflow)
{
    const auto makePacket = [](SeqNumberType number) {
        IPacket::Ptr packet = std::make_unique<Packet>(1400);
        packet->SetSeqNumber(number);
        return packet;
    };
    constexpr PacketNumber Overflow = PacketNumber { 1 } << 32U;
    RecvQueue queue(Overflow - 2);
    const std::vector<SeqNumberType> numbers { 0xFFFFFFFEU, 0xFFFFFFFFU, 0U, 1U };
    for (const SeqNumberType number : numbers) {
        EXPECT_EQ(queue.AddPacket(makePacket(number)).first, RecvQueueStatus::New) << number;
    }
    queue.ProccessUnorderedPackets();

    IPacket::List result;
    queue.GetUserData().LockedSwap(result);
    std::vector<SeqNumberType> received;
    for (auto& packet : result) {
        received.push_back(packet->GetSeqNumber());
    }
    EXPECT_EQ(received, numbers);
    EXPECT_EQ(queue.GetLastAck(), Overflow + 1);
    const auto acks = queue.TakeSelectiveAcks();
    EXPECT_EQ(std::vector<PacketNumber>(acks.begin(), acks.end()), (std::vector<PacketNumber> { Overflow - 2, Overflow - 1, Overflow, Overflow + 1 }));
    EXPECT_EQ(queue.AddPacket(makePacket(0xFFFFFFFFU)).first, RecvQueueStatus::Duplicated);

    // The other side was started anew: it begins with 1.
    EXPECT_TRUE(queue.Reset().empty());
    EXPECT_EQ(queue.AddPacket(makePacket(1)).first, RecvQueueStatus::New);
    queue.ProccessUnorderedPackets();
    EXPECT_EQ(queue.GetLastAck(), 1U);
}
} // namespace FastTransport::Protocol
