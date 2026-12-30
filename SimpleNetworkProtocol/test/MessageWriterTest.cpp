#include "MessageWriter.hpp"
#include "MessageReader.hpp"
#include "TestPacketSize.hpp"
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

#include "IPacket.hpp"
#include "Packet.hpp"

namespace FastTransport::Protocol {

namespace {
    std::vector<std::byte> NumberedBytes(std::size_t size)
    {
        std::vector<std::byte> bytes(size);
        for (std::size_t i = 0; i < size; ++i) {
            bytes[i] = static_cast<std::byte>(i % 251);
        }
        return bytes;
    }
} // namespace

TEST(MessageWriter, Payload)
{
    IPacket::List freePackets;
    for (int i = 0; i < 1; i++) {
        auto packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
        std::array<std::byte, 1000> payload {};
        packet->SetPayload(payload);
        freePackets.push_back(std::move(packet));
    }

    MessageWriter writer(std::move(freePackets));

    int value = 957;
    writer << value;
    writer << value;
    writer << value;

    value = 958;
    writer << value;
    writer << value;
    writer << value;

    auto packets = writer.GetWritedPackets();
    EXPECT_EQ(packets.size(), 1);

    auto& packet = packets.front();
    const auto& payload = packet->GetPayload();
    int packetsSize = 0;
    std::memcpy(&packetsSize, payload.data(), sizeof(packetsSize));
    EXPECT_EQ(packetsSize, 1);

    std::array<int, 3> values {};
    std::memcpy(values.data(), payload.subspan(MessageWriter::HeaderSize).data(), sizeof(values));
    for (const auto& value : values) {
        EXPECT_EQ(value, 957);
    }

    std::memcpy(values.data(), payload.subspan(MessageWriter::HeaderSize + 12).data(), sizeof(values));
    for (const auto& value : values) {
        EXPECT_EQ(value, 958);
    }
}

TEST(MessageWriter, Empty)
{
    IPacket::List freePackets;
    const int packetsSize = 100;
    for (int i = 0; i < packetsSize; i++) {
        auto packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
        std::array<std::byte, 1000> payload {};
        packet->SetPayload(payload);
        freePackets.push_back(std::move(packet));
    }

    MessageWriter writer(std::move(freePackets));

    const auto writedPackets = writer.GetWritedPackets();
    EXPECT_TRUE(writedPackets.empty());

    const auto packets = writer.GetPackets();
    EXPECT_EQ(packets.size(), packetsSize);
}

TEST(MessageWriter, WriteIPacketList)
{
    IPacket::List freePackets;
    for (int i = 0; i < 100; i++) {
        auto packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
        std::array<std::byte, 1000> payload {};
        packet->SetPayload(payload);
        freePackets.push_back(std::move(packet));
    }

    MessageWriter writer(std::move(freePackets));

    std::array<std::byte, 1000> testData {};
    for (auto& byte : testData) {
        byte = std::byte { 64 };
    }
    IPacket::List sendPackets;
    sendPackets.push_back(std::make_unique<Packet>(1200));
    sendPackets.back()->SetPayload(testData);

    EXPECT_TRUE(std::equal(testData.begin(), testData.end(), sendPackets.back()->GetPayload().begin(), sendPackets.back()->GetPayload().end()));

    EXPECT_EQ(sendPackets.size(), 1);
    writer << std::move(sendPackets);

    auto writedPackets = writer.GetWritedPackets();
    EXPECT_EQ(writedPackets.size(), 2);
    EXPECT_THAT(writedPackets.back()->GetPayload(), ::testing::ElementsAreArray(testData.begin(), testData.end()));
}

// Packets were sent with what an earlier message left after the end.
TEST(MessageWriter, PacketsEndWhereTheirDataEnds)
{
    MessageWriter request(FastTransport::Test::CreateBuffers(3));
    request << 957;
    auto requestPackets = request.GetWritedPackets();
    ASSERT_EQ(requestPackets.size(), 1U);
    EXPECT_EQ(requestPackets.front()->GetPayload().size(), MessageWriter::HeaderSize + sizeof(int));

    // Two packets, the first one full.
    MessageWriter large(FastTransport::Test::CreateBuffers(3));
    const std::vector<std::byte> bytes(FastTransport::Test::PayloadSize());
    large.write(bytes.data(), bytes.size());
    auto largePackets = large.GetWritedPackets();
    ASSERT_EQ(largePackets.size(), 2U);
    EXPECT_EQ(largePackets.front()->GetPayload().size(), FastTransport::Test::PayloadSize());
    EXPECT_EQ(largePackets.back()->GetPayload().size(), std::size_t { MessageWriter::HeaderSize });

    // Before data in packets of its own, and after it.
    MessageWriter response(FastTransport::Test::CreateBuffers(4));
    response << 957;
    auto data = FastTransport::Test::CreateBuffers(2);
    for (auto& packet : data) {
        packet->SetPayloadSize(packet->GetCapacity());
    }
    response << std::move(data);
    response << 958;
    MessageReader reader(response.GetWritedPackets());
    int value = 0;
    reader >> value;
    EXPECT_EQ(value, 957);
    IPacket::List readData;
    reader >> readData;
    EXPECT_EQ(readData.size(), 2U);
    reader >> value;
    EXPECT_EQ(value, 958);
    EXPECT_FALSE(reader.IsBad());
    auto rest = reader.GetPackets();
    ASSERT_EQ(rest.size(), 2U);
    EXPECT_EQ(rest.front()->GetPayload().size(), MessageWriter::HeaderSize + sizeof(int) + sizeof(std::size_t));
    EXPECT_EQ(rest.back()->GetPayload().size(), sizeof(int));
}

TEST(MessageWriter, WriteTrivialAndIPacketList)
{
    IPacket::List packets;
    for (int i = 0; i < 100; i++) {
        auto packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
        std::array<std::byte, 1000> payload {};
        packet->SetPayload(payload);
        packets.push_back(std::move(packet));
    }

    MessageWriter writer(std::move(packets));

    const int value = 9575;
    writer << value;

    auto dataPackates = writer.GetDataPackets(10);
    std::array<std::byte, 1000> testData {};
    for (auto& byte : testData) {
        byte = std::byte { 64 };
    }
    for (auto& packet : dataPackates) {
        packet->SetPayload(testData);
    }

    EXPECT_EQ(dataPackates.size(), 10);
    for (auto& packet : dataPackates) {
        EXPECT_THAT(packet->GetPayload(), ::testing::ElementsAreArray(testData.begin(), testData.end()));
    }

    writer << std::move(dataPackates);
    writer << value;

    auto writedPackets = writer.GetWritedPackets();
    EXPECT_EQ(writedPackets.size(), 12);

    IPacket::List expectedData;
    auto begin = writedPackets.begin();
    begin++;
    expectedData.splice(writedPackets, begin, --writedPackets.end());
    EXPECT_EQ(expectedData.size(), 10);
    for (auto& packet : expectedData) {
        EXPECT_THAT(packet->GetPayload(), ::testing::ElementsAreArray(testData.begin(), testData.end()));
    }
}

TEST(MessageWriter, WriteBigArray)
{
    IPacket::List freePackets;
    for (int i = 0; i < 100; i++) {
        auto packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
        std::array<std::byte, 1000> payload {};
        packet->SetPayload(payload);
        freePackets.push_back(std::move(packet));
    }

    MessageWriter writer(std::move(freePackets));

    const auto testData = NumberedBytes(2000);

    writer.write(testData.data(), testData.size());

    MessageReader reader(writer.GetWritedPackets());
    std::vector<std::byte> read(testData.size());
    reader.read(read.data(), read.size());
    EXPECT_FALSE(reader.IsBad());
    EXPECT_EQ(read, testData);
}

TEST(MessageWriter, WriteBigSpan)
{
    IPacket::List freePackets;
    for (int i = 0; i < 100; i++) {
        auto packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
        std::array<std::byte, 1000> payload {};
        packet->SetPayload(payload);
        freePackets.push_back(std::move(packet));
    }

    MessageWriter writer(std::move(freePackets));

    const auto testData = NumberedBytes(2000);

    writer << std::span(testData);

    MessageReader reader(writer.GetWritedPackets());
    std::size_t size = 0;
    reader >> size;
    ASSERT_EQ(size, testData.size());
    std::vector<std::byte> read(size);
    reader.read(read.data(), read.size());
    EXPECT_FALSE(reader.IsBad());
    EXPECT_EQ(read, testData);
}

// Regression: when write() crossed a packet boundary, the next chunk was
// copied into the previous packet at offset 0 (the reference to the current
// packet was assigned to, not rebound), corrupting the header and leaving the
// next packet empty.
TEST(MessageWriter, WriteAcrossPacketBoundaryKeepsDataInOrder)
{
    IPacket::List freePackets;
    for (int i = 0; i < 10; i++) {
        freePackets.push_back(std::make_unique<Packet>(FastTransport::Test::WireSize()));
    }

    MessageWriter writer(std::move(freePackets));

    std::vector<std::byte> testData(4 * FastTransport::Test::PayloadSize());
    for (std::size_t i = 0; i < testData.size(); i++) {
        testData[i] = static_cast<std::byte>(i % 251);
    }

    writer.write(testData.data(), testData.size());

    auto writedPackets = writer.GetWritedPackets();
    ASSERT_GT(writedPackets.size(), 2);

    std::uint32_t packetsSize = 0;
    std::memcpy(&packetsSize, writedPackets.front()->GetPayload().data(), sizeof(packetsSize));
    EXPECT_EQ(packetsSize, writedPackets.size());

    std::vector<std::byte> readData;
    bool first = true;
    for (auto& packet : writedPackets) {
        auto payload = packet->GetPayload();
        if (first) {
            payload = payload.subspan(MessageWriter::HeaderSize);
            first = false;
        }
        const auto readSize = std::min(payload.size(), testData.size() - readData.size());
        readData.insert(readData.end(), payload.begin(), payload.begin() + static_cast<std::ptrdiff_t>(readSize));
    }

    EXPECT_EQ(readData, testData);
}
} // namespace FastTransport::Protocol
