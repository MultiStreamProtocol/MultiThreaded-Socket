#include "Packet.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <set>
#include <span>
#include <vector>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "PayloadSize.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {
TEST(PacketTest, Payload)
{
    IPacket::Ptr packet(new Packet(FastTransport::Test::WireSize()));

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
    IPacket::Ptr packet(new Packet(FastTransport::Test::WireSize()));

    std::vector<IPacket::ElementType> writeBytes1(FastTransport::Test::PayloadSize() - 1, IPacket::ElementType { 1 });
    packet->SetPayload(writeBytes1);
    const auto buffer1 = FastTransport::Test::GetBytes(*packet);
    EXPECT_TRUE(std::equal(buffer1.begin() + HeaderSize, buffer1.end(), writeBytes1.begin(), writeBytes1.end()));

    std::vector<IPacket::ElementType> writeBytes2(FastTransport::Test::PayloadSize() / 2, IPacket::ElementType { 100 });
    packet->SetPayload(writeBytes2);
    const auto buffer2 = FastTransport::Test::GetBytes(*packet);
    EXPECT_TRUE(std::equal(buffer2.begin() + HeaderSize, buffer2.end(), writeBytes2.begin(), writeBytes2.end()));

    std::vector<IPacket::ElementType> writeBytes3(FastTransport::Test::PayloadSize(), IPacket::ElementType { 200 });
    packet->SetPayload(writeBytes3);
    const auto buffer3 = FastTransport::Test::GetBytes(*packet);
    EXPECT_TRUE(std::equal(buffer3.begin() + HeaderSize, buffer3.end(), writeBytes3.begin(), writeBytes3.end()));

    std::vector<SeqNumberType> writeBytes4(MaxAcksSize, 300);
    packet->SetAcks(writeBytes4);
    const auto readBytes3 = FastTransport::Test::GetBytes(*packet);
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

// Payloads of whole pages lay 20 bytes after one, behind the header. A file system that
// wants aligned memory for a direct write then copied them, or refused.
TEST(PacketTest, WholePagesBeginAtAPage)
{
    static constexpr std::size_t PayloadSize = 2 * PageSize;
    static constexpr std::size_t Count = 100;
    auto packets = UDPQueue::CreateBuffers(Count, PayloadSize);
    ASSERT_EQ(packets.size(), Count);

    std::set<std::uintptr_t> places;
    for (auto& packet : packets) {
        ASSERT_EQ(packet->GetCapacity(), PayloadSize);
        const auto payload = packet->GetPayloadBuffer();
        ASSERT_EQ(payload.size(), PayloadSize);
        const auto place = reinterpret_cast<std::uintptr_t>(payload.data()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        EXPECT_EQ(place % PageSize, 0U);
        EXPECT_TRUE(places.insert(place).second);
    }
    EXPECT_EQ(*places.rbegin() - *places.begin(), (Count - 1) * PayloadSize) << "no room between them";
}

// The packets share the memory: it must stay as long as one of them.
TEST(PacketTest, PagesStayUntilTheLastPacket)
{
    auto packets = UDPQueue::CreateBuffers(3, PageSize);
    const std::vector<std::byte> payload(PageSize, std::byte { 7 });
    auto last = packets.TryGenerate(1);
    last.front()->SetPayload(payload);
    packets = {};
    EXPECT_TRUE(std::ranges::equal(last.front()->GetPayload(), payload));
}

TEST(PacketTest, SetDatagram)
{
    for (const std::size_t capacity : { DefaultPayloadSize, PageSize }) {
        auto packets = UDPQueue::CreateBuffers(2, capacity);
        auto& source = *packets.front();
        auto& target = *packets.back();
        source.SetMagic();
        source.SetPacketType(PacketType::Data);
        source.SetSeqNumber(5);
        source.SetPayload(std::vector<std::byte>(100, std::byte { 3 }));
        const auto datagram = FastTransport::Test::GetBytes(source);
        ASSERT_EQ(datagram.size(), HeaderSize + 100);

        target.SetDatagram(datagram);
        EXPECT_TRUE(target.IsValid());
        EXPECT_EQ(target.GetSeqNumber(), 5U);
        EXPECT_TRUE(std::ranges::equal(target.GetPayload(), source.GetPayload()));

        target.SetDatagram(std::span(datagram).first(datagram.size() - 1));
        EXPECT_FALSE(target.IsValid());
        target.SetDatagram(std::span(datagram).first(4));
        EXPECT_FALSE(target.IsValid()) << "the rest of the header is of an earlier one";
    }
}

} // namespace FastTransport::Protocol
