#include "Packet.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <span>
#include <vector>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"

namespace FastTransport::Protocol {
TEST(PacketTest, Payload)
{
    static constexpr int PacketSize = 1400;
    IPacket::Ptr packet(new Packet(PacketSize));

    std::vector<IPacket::ElementType> writeBytes1(FastTransport::Test::PayloadSize() - 1, IPacket::ElementType { 1 });
    packet->SetPayload(writeBytes1);
    const auto readBytes1 = packet->GetPayload();
    EXPECT_TRUE(std::ranges::equal(readBytes1, writeBytes1));

    std::vector<IPacket::ElementType> writeBytes2(FastTransport::Test::PayloadSize() / 2, IPacket::ElementType { 100 });
    packet->SetPayload(writeBytes2);
    const auto readBytes2 = packet->GetPayload();
    EXPECT_TRUE(std::ranges::equal(readBytes2, writeBytes2));

    std::vector<IPacket::ElementType> writeBytes3(FastTransport::Test::PayloadSize(), IPacket::ElementType { 200 });
    packet->SetPayload(writeBytes3);
    const auto readBytes3 = packet->GetPayload();
    EXPECT_TRUE(std::ranges::equal(readBytes3, writeBytes3));
}

TEST(PacketTest, Acks)
{
    static constexpr int PacketSize = 1400;
    IPacket::Ptr packet(new Packet(PacketSize));

    std::vector<SeqNumberType> writeBytes1(MaxAcksSize - 1, 100);
    packet->SetAcks(writeBytes1);
    const auto readBytes1 = packet->GetAcks();
    EXPECT_TRUE(std::ranges::equal(readBytes1, writeBytes1));

    std::vector<SeqNumberType> writeBytes2(MaxAcksSize / 2, 200);
    packet->SetAcks(writeBytes2);
    const auto readBytes2 = packet->GetAcks();
    EXPECT_TRUE(std::ranges::equal(readBytes2, writeBytes2));

    std::vector<SeqNumberType> writeBytes3(MaxAcksSize, 300);
    packet->SetAcks(writeBytes3);
    const auto readBytes3 = packet->GetAcks();
    EXPECT_TRUE(std::ranges::equal(readBytes3, writeBytes3));
}

TEST(PacketTest, PacketBuffer)
{
    static constexpr int PacketSize = 1400;
    IPacket::Ptr packet(new Packet(PacketSize));

    std::vector<IPacket::ElementType> writeBytes1(FastTransport::Test::PayloadSize() - 1, IPacket::ElementType { 1 });
    packet->SetPayload(writeBytes1);
    const auto buffer1 = packet->GetBuffer();
    EXPECT_TRUE(std::equal(buffer1.begin() + HeaderSize, buffer1.end(), writeBytes1.begin(), writeBytes1.end()));

    std::vector<IPacket::ElementType> writeBytes2(FastTransport::Test::PayloadSize() / 2, IPacket::ElementType { 100 });
    packet->SetPayload(writeBytes2);
    const auto buffer2 = packet->GetBuffer();
    EXPECT_TRUE(std::equal(buffer2.begin() + HeaderSize, buffer2.end(), writeBytes2.begin(), writeBytes2.end()));

    std::vector<IPacket::ElementType> writeBytes3(FastTransport::Test::PayloadSize(), IPacket::ElementType { 200 });
    packet->SetPayload(writeBytes3);
    const auto buffer3 = packet->GetBuffer();
    EXPECT_TRUE(std::equal(buffer3.begin() + HeaderSize, buffer3.end(), writeBytes3.begin(), writeBytes3.end()));

    std::vector<SeqNumberType> writeBytes4(MaxAcksSize, 300);
    packet->SetAcks(writeBytes4);
    const auto readBytes3 = packet->GetBuffer();
    EXPECT_TRUE(readBytes3.size() == (writeBytes4.size() * sizeof(SeqNumberType)) + HeaderSize);
}

// The size of the buffer was checked, not that of the datagram.
TEST(PacketTest, IsValidChecksTheReceivedSize)
{
    static constexpr int PacketSize = 1400;
    static constexpr std::size_t PayloadSize = 100;
    IPacket::Ptr packet(new Packet(PacketSize));
    packet->SetMagic();
    packet->SetPacketType(PacketType::Data);
    packet->SetPayloadSize(PayloadSize);
    EXPECT_TRUE(packet->IsValid()) << "made here";

    packet->SetReceivedSize(HeaderSize + PayloadSize);
    EXPECT_TRUE(packet->IsValid());
    packet->SetReceivedSize(HeaderSize + PayloadSize - 1);
    EXPECT_FALSE(packet->IsValid());

    packet->SetPayloadSize(0);
    packet->SetReceivedSize(HeaderSize);
    EXPECT_TRUE(packet->IsValid());
    packet->SetReceivedSize(HeaderSize - 1);
    EXPECT_FALSE(packet->IsValid());
    packet->SetReceivedSize(4);
    EXPECT_FALSE(packet->IsValid());
    packet->SetReceivedSize(PacketSize);
    EXPECT_TRUE(packet->IsValid()) << "the size of an earlier datagram is forgotten";

    packet->SetPayloadSize(PacketSize - HeaderSize);
    EXPECT_TRUE(packet->IsValid());
    packet->SetPayloadSize(PacketSize - HeaderSize + 1);
    EXPECT_FALSE(packet->IsValid());
    packet->SetReceivedSize(PacketSize + 1);
    EXPECT_FALSE(packet->IsValid()) << "never more than the buffer";
}

} // namespace FastTransport::Protocol
