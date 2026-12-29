#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "TestPacketSize.hpp"
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "CutMessage.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "Packet.hpp"

namespace FastTransport::Protocol {

namespace {

    IPacket::List MakePackets(int count)
    {
        IPacket::List packets;
        for (int i = 0; i < count; i++) {
            packets.push_back(std::make_unique<Packet>(FastTransport::Test::WireSize()));
            packets.back()->SetPayloadSize(FastTransport::Test::PayloadSize());
        }
        return packets;
    }

    // A reader is moved into its job: it must know the end of the message after
    // that too.
    void ForFreshAndMoved(const std::function<IPacket::List()>& makeMessage, const std::function<void(MessageReader&)>& check)
    {
        {
            SCOPED_TRACE("fresh");
            MessageReader reader(makeMessage());
            check(reader);
        }
        {
            SCOPED_TRACE("moved");
            MessageReader source(makeMessage());
            MessageReader reader(std::move(source));
            check(reader);
        }
    }

    void ExpectAtEnd(MessageReader& reader)
    {
        std::uint64_t value = 7;
        reader >> value;
        EXPECT_EQ(value, 0U);
        EXPECT_TRUE(reader.IsBad());
    }

} // namespace

TEST(MessageReader, Payload)
{
    std::vector<std::uint32_t> testData(100);
    testData[0] = 1;
    testData[1] = 2; // the ID, two words
    testData[2] = 3;
    testData[3] = 0xFFFFFFFF;

    IPacket::Ptr packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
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
        freePackets.push_back(std::make_unique<Packet>(FastTransport::Test::WireSize()));
    }
    MessageWriter writer(std::move(freePackets));

    constexpr std::uint64_t Header = 0x1122334455667788;
    std::vector<std::byte> testData(4 * FastTransport::Test::PayloadSize());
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

// The bounds were checked with assert only: a release build went on reading past
// the last packet.
TEST(MessageReader, CutMessageGivesZeros)
{
    constexpr std::uint32_t Number = 0x12345678;
    const std::string name(FastTransport::Test::PayloadSize() - 25, 'n'); // the fields after it are in the next packet
    const std::vector<std::uint64_t> values { 1, 2, 3 };
    const std::filesystem::path path = "some/path";

    constexpr std::size_t NumberEnd = MessageWriter::HeaderSize + sizeof(Number);
    const std::size_t nameEnd = NumberEnd + sizeof(std::uint64_t) + name.size();
    const std::size_t valuesEnd = nameEnd + sizeof(std::uint64_t) + (values.size() * sizeof(std::uint64_t));
    const std::size_t pathEnd = valuesEnd + sizeof(std::uint64_t) + path.native().size();
    ASSERT_GT(pathEnd, FastTransport::Test::PayloadSize());

    for (std::size_t cut = MessageWriter::HeaderSize; cut <= pathEnd; ++cut) {
        SCOPED_TRACE("cut at " + std::to_string(cut));
        const auto makeMessage = [&] {
            MessageWriter writer(MakePackets(2));
            writer << Number << name << std::span<const std::uint64_t>(values) << path;
            return FastTransport::Test::CutMessage(writer.GetWritedPackets(), cut);
        };
        ForFreshAndMoved(makeMessage, [&](MessageReader& reader) {
            std::uint32_t number = 7;
            std::string readName = "old";
            std::vector<std::uint64_t> readValues { 7 };
            std::filesystem::path readPath = "old";
            reader >> number >> readName >> readValues >> readPath;
            EXPECT_EQ(number, cut >= NumberEnd ? Number : 0U);
            EXPECT_EQ(readName, cut >= nameEnd ? name : std::string());
            EXPECT_EQ(readValues, cut >= valuesEnd ? values : std::vector<std::uint64_t>());
            EXPECT_EQ(readPath.native(), cut >= pathEnd ? path.native() : std::string());
            EXPECT_EQ(reader.IsBad(), cut < pathEnd);
            ExpectAtEnd(reader);
        });
    }
}

// resize was called with the length in the message.
TEST(MessageReader, HugeLengthAllocatesNothing)
{
    constexpr std::uint64_t Huge = 1ULL << 63U;
    // As many bytes as 8, if the multiplication overflows.
    constexpr std::uint64_t Overflowing = (1ULL << 61U) + 1;
    for (const std::uint64_t length : { Huge, Overflowing, std::uint64_t { FastTransport::Test::PayloadSize() } }) {
        SCOPED_TRACE("length " + std::to_string(length));
        const auto makeMessage = [&] {
            MessageWriter writer(MakePackets(1));
            writer << length;
            return writer.GetWritedPackets();
        };
        ForFreshAndMoved(makeMessage, [](MessageReader& reader) {
            std::string value = "old";
            reader >> value;
            EXPECT_TRUE(value.empty());
            EXPECT_TRUE(reader.IsBad());
            ExpectAtEnd(reader);
        });
        ForFreshAndMoved(makeMessage, [](MessageReader& reader) {
            std::vector<std::uint64_t> value { 7 };
            reader >> value;
            EXPECT_TRUE(value.empty());
            EXPECT_TRUE(reader.IsBad());
            ExpectAtEnd(reader);
        });
    }
}

TEST(MessageReader, PacketListKeepsToTheMessage)
{
    constexpr std::size_t Following = 3;
    for (const std::size_t count : { std::size_t { 0 }, std::size_t { 1 }, std::size_t { 2 }, Following, Following + 1, ~std::size_t { 0 } }) {
        SCOPED_TRACE("count " + std::to_string(count));
        const auto makeMessage = [&] {
            MessageWriter writer(MakePackets(1));
            writer << count;
            auto message = writer.GetWritedPackets();
            auto following = MakePackets(Following);
            std::uint8_t number = 0;
            for (auto& packet : following) {
                packet->GetPayload().front() = std::byte { ++number };
            }
            message.splice(std::move(following));
            return message;
        };
        ForFreshAndMoved(makeMessage, [&](MessageReader& reader) {
            const bool fits = count <= Following;
            const std::size_t expected = fits ? count : 0;
            IPacket::List taken;
            reader >> taken;
            EXPECT_EQ(taken.size(), expected);
            EXPECT_EQ(reader.IsBad(), !fits);

            // It goes on in the packet after them.
            std::uint8_t number = 77;
            reader >> number;
            EXPECT_EQ(number, count < Following ? count + 1 : 0U);
            EXPECT_EQ(reader.IsBad(), count >= Following);
            EXPECT_EQ(reader.GetPackets().size(), 1 + Following - expected);
        });
    }
}

TEST(MessageReader, PartsLongerThanTheMessage)
{
    static constexpr std::array<std::byte, 10> Bytes {};
    const auto makeMessage = [] {
        MessageWriter writer(MakePackets(1));
        writer << FastTransport::Test::PayloadSize();
        writer.write(Bytes.data(), Bytes.size());
        return writer.GetWritedPackets();
    };
    ForFreshAndMoved(makeMessage, [](MessageReader& reader) {
        EXPECT_EQ(reader.ReadParts().Size(), Bytes.size());
        EXPECT_TRUE(reader.IsBad());
        EXPECT_EQ(reader.ReadParts().Size(), 0U);
    });
}

TEST(MessageReader, WithoutAMessage)
{
    MessageReader none;
    EXPECT_FALSE(none.IsBad());
    ExpectAtEnd(none);
    EXPECT_TRUE(none.GetFreePackets().empty());

    ForFreshAndMoved([] { return IPacket::List(); }, [](MessageReader& reader) {
        EXPECT_TRUE(reader.IsBad());
        EXPECT_EQ(reader.GetId(), 0U);
        ExpectAtEnd(reader);
        EXPECT_TRUE(reader.GetFreePackets().empty());
        EXPECT_TRUE(reader.GetPackets().empty()); });
}

TEST(MessageReader, FirstPacketShorterThanTheHeader)
{
    const auto makeMessage = [] {
        auto packets = MakePackets(2);
        packets.front()->SetPayloadSize(MessageWriter::HeaderSize - 1);
        return packets;
    };
    ForFreshAndMoved(makeMessage, [](MessageReader& reader) {
        EXPECT_TRUE(reader.IsBad());
        EXPECT_EQ(reader.GetId(), 0U);
        ExpectAtEnd(reader);
        EXPECT_EQ(reader.GetPackets().size(), 2U) << "they go back to their pool";
        EXPECT_TRUE(reader.IsBad());
    });
}

} // namespace FastTransport::Protocol
