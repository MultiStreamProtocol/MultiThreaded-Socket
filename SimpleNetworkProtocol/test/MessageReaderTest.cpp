#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "IPacket.hpp"
#include "Packet.hpp"

namespace FastTransport::Protocol {

TEST(MessageReader, Payload)
{
    std::vector<std::uint32_t> testData(100);
    testData[0] = 1;
    testData[1] = 2; // the ID, two words
    testData[2] = 3;
    testData[3] = 0xFFFFFFFF;

    IPacket::Ptr packet = std::make_unique<Packet>(1500);
    packet->SetPayload(std::as_bytes(std::span<std::uint32_t>(testData)));
    IPacket::List packets;
    packets.push_back(std::move(packet));
    MessageReader reader(std::move(packets));
    EXPECT_EQ(reader.GetId(), 0x0000000300000002U);

    std::array<std::uint32_t, 97> payload {};
    const auto bytePayload = std::as_writable_bytes(std::span<std::uint32_t>(payload));
    reader.read(bytePayload.data(), bytePayload.size());
    EXPECT_THAT(payload, ::testing::ElementsAreArray(testData.begin() + 3, testData.end()));
}

// One read() that spans several packets must continue in the next packet. It
// used to assign to a reference instead of moving to the next packet, so it
// read the first packet again: a filesystem write larger than one packet
// reached the server corrupted.
TEST(MessageReader, ReadAcrossPacketBoundary)
{
    IPacket::List freePackets;
    for (int i = 0; i < 10; i++) {
        freePackets.push_back(std::make_unique<Packet>(1500));
    }
    MessageWriter writer(std::move(freePackets));

    constexpr std::uint64_t Header = 0x1122334455667788;
    std::vector<std::byte> testData(5000);
    for (std::size_t i = 0; i < testData.size(); i++) {
        testData[i] = static_cast<std::byte>(i % 251);
    }
    writer << Header;
    writer << std::span<const std::byte>(testData);
    auto writedPackets = writer.GetWritedPackets();
    ASSERT_GT(writedPackets.size(), 2);

    MessageReader reader(std::move(writedPackets));
    std::uint64_t header = 0;
    std::vector<std::byte> readData;
    reader >> header;
    reader >> readData;

    EXPECT_EQ(header, Header);
    EXPECT_EQ(readData, testData);
}

} // namespace FastTransport::Protocol
