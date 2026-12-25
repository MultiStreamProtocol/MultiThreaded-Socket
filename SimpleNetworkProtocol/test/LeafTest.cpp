#include "Leaf.hpp"
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>

#include "ByteStream.hpp"
#include "FileTree.hpp"
#include "LeafSerializer.hpp"
#include "Packet.hpp"

namespace {

using FastTransport::FileSystem::Leaf;

std::shared_ptr<Leaf> GetTestLeaf()
{
    auto root = std::make_shared<Leaf>("test", std::filesystem::file_type::directory, 0, nullptr);

    root->AddChild(
            "folder1",
            std::filesystem::file_type::directory, 0)
        .AddChild(
            "file1",
            std::filesystem::file_type::regular, 100);

    Leaf& folder2 = root->AddChild(
        "folder2",
        std::filesystem::file_type::directory, 0);

    folder2.AddChild(
        "file2_1",
        std::filesystem::file_type::regular, 200);
    folder2.AddChild(
        "file2_2",
        std::filesystem::file_type::regular, 300);

    return root;
}

void CompareLeaf(const Leaf& left, const Leaf& right) // NOLINT(misc-no-recursion)
{
    EXPECT_EQ(left.GetName(), right.GetName());
    EXPECT_EQ(left.GetType(), right.GetType());
    EXPECT_EQ(left.GetChildren().size(), right.GetChildren().size());

    for (const auto& [name, child] : left.GetChildren()) {
        const auto& rightChild = right.GetChildren().find(name);
        if (rightChild == right.GetChildren().end()) {
            FAIL() << "Child not found: " << name;
            break;
        }

        CompareLeaf(*child, *rightChild->second);
    }
}

FastTransport::Protocol::IPacket::List GetTestData(size_t size, char value)
{
    FastTransport::Protocol::IPacket::List data;
    std::array<std::byte, 1400> buffer {};
    for (auto& byte : buffer) {
        byte = std::byte(value);
    }

    while (size > 0) {
        auto packet = std::make_unique<FastTransport::Protocol::Packet>(1500);
        packet->SetPayload(buffer);
        packet->SetPayloadSize(std::min(size, buffer.size()));
        size -= packet->GetPayload().size();
        data.push_back(std::move(packet));
    }

    return data;
}

} // namespace

namespace FastTransport::FileSystem {

TEST(LeafTest, LeafSerializationTest)
{
    const auto root = GetTestLeaf();

    std::basic_stringstream<std::byte> stream;
    OutputByteStream<std::basic_stringstream<std::byte>> out(stream);

    LeafSerializer::Serialize(*root, out);

    InputByteStream<std::basic_stringstream<std::byte>> input(stream);
    const auto deserializedRoot = LeafSerializer::Deserialize(input, nullptr);

    CompareLeaf(*root, *deserializedRoot);
}

TEST(LeafTest, LeafGetDataTest)
{
    Leaf root("test", std::filesystem::file_type::regular, 1024L * 1024, nullptr);

    Protocol::IPacket::List data;
    constexpr size_t PacketSize = 1400;
    std::array<std::byte, PacketSize> buffer {};
    char value = 0;
    for (auto& byte : buffer) {
        byte = std::byte(value++);
    }

    constexpr size_t PacketNumber = 200;
    for (uint i = 0; i < PacketNumber; i++) {
        auto packet = std::make_unique<Protocol::Packet>(1500);
        packet->SetPayload(buffer);
        data.push_back(std::move(packet));
    }

    root.AddData(0, PacketNumber * PacketSize, std::move(data));

    auto buffer2 = root.GetData(0, 1400);
    EXPECT_EQ(buffer2.spans.size(), 1U);
    std::span<const std::byte> span(buffer2.spans[0].data, buffer2.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer.begin(), buffer.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                                                                                  // j
                                                                                  //
    auto buffer3 = root.GetData(1, 1399);
    EXPECT_EQ(buffer3.spans.size(), 1U);
    span = std::span<const std::byte>(buffer3.spans[0].data, buffer3.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(std::next(buffer.begin()), buffer.end()));
    //
    auto buffer4 = root.GetData(0, 1399);
    EXPECT_EQ(buffer4.spans.size(), 1U);
    span = std::span<const std::byte>(buffer4.spans[0].data, buffer4.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer.begin(), std::prev(buffer.end())));
    //
    auto buffer5 = root.GetData(1, 2798);
    EXPECT_EQ(buffer5.spans.size(), 2U);
    span = std::span<const std::byte>(buffer5.spans[0].data, buffer5.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(std::next(buffer.begin()), buffer.end()));
    span = std::span<const std::byte>(buffer5.spans[1].data, buffer5.spans[1].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer.begin(), std::prev(buffer.end())));
    //
    auto buffer6 = root.GetData(1401, 2798);
    EXPECT_EQ(buffer6.spans.size(), 2U);
    span = std::span<const std::byte>(buffer6.spans[0].data, buffer6.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(std::next(buffer.begin()), buffer.end()));
    span = std::span<const std::byte>(buffer6.spans[1].data, buffer6.spans[1].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer.begin(), std::prev(buffer.end())));
}

TEST(LeafTest, LeafAddDataTest)
{
    Leaf root("test", std::filesystem::file_type::regular, 1024L * 1024, nullptr);

    Protocol::IPacket::List data;
    constexpr size_t PacketSize = 1400;
    std::array<std::byte, PacketSize> buffer0 {};
    for (auto& byte : buffer0) {
        byte = std::byte(0);
    }
    auto packet0 = std::make_unique<Protocol::Packet>(1500);
    packet0->SetPayload(buffer0);
    data.push_back(std::move(packet0));

    root.AddData(0, PacketSize, std::move(data));

    Protocol::IPacket::List data2;
    std::array<std::byte, PacketSize> buffer1 {};
    for (auto& byte : buffer1) {
        byte = std::byte(1);
    }
    auto packet1 = std::make_unique<Protocol::Packet>(1500);
    packet1->SetPayload(buffer1);
    data2.push_back(std::move(packet1));

    root.AddData(1400, PacketSize, std::move(data2));

    auto result1 = root.GetData(0, 2800);

    EXPECT_EQ(result1.spans.size(), 2U);
    auto span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer0.begin(), buffer0.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    span = std::span<const std::byte>(result1.spans[1].data, result1.spans[1].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer1.begin(), buffer1.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

TEST(LeafTest, LeafAddDifferentRangeDataTest)
{
    Leaf root("test", std::filesystem::file_type::regular, 1024L * 1024, nullptr);

    Protocol::IPacket::List data;
    constexpr size_t PacketSize = 1400;
    std::array<std::byte, PacketSize> buffer0 {};
    for (auto& byte : buffer0) {
        byte = std::byte(0);
    }
    auto packet0 = std::make_unique<Protocol::Packet>(1500);
    packet0->SetPayload(buffer0);
    data.push_back(std::move(packet0));

    root.AddData(0, PacketSize, std::move(data));

    auto result1 = root.GetData(0, 1400);

    EXPECT_EQ(result1.spans.size(), 1U);
    auto span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer0.begin(), buffer0.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    Protocol::IPacket::List data2;
    std::array<std::byte, PacketSize> buffer1 {};
    for (auto& byte : buffer1) {
        byte = std::byte(1);
    }
    auto packet1 = std::make_unique<Protocol::Packet>(1500);
    packet1->SetPayload(buffer1);
    data2.push_back(std::move(packet1));

    root.AddData(1400, PacketSize, std::move(data2));

    result1 = root.GetData(0, 1400);

    EXPECT_EQ(result1.spans.size(), 1U);
    span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer0.begin(), buffer0.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    result1 = root.GetData(1400, 1400);
    span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer1.begin(), buffer1.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

TEST(LeafTest, LeafAddDifferentRangeDataTest2)
{
    Leaf root("test", std::filesystem::file_type::regular, 1024L * 1024, nullptr);
    Protocol::IPacket::List data;
    constexpr size_t PacketSize = 1400;

    Protocol::IPacket::List data2;
    std::array<std::byte, PacketSize> buffer1 {};
    for (auto& byte : buffer1) {
        byte = std::byte(1);
    }
    auto packet1 = std::make_unique<Protocol::Packet>(1500);
    packet1->SetPayload(buffer1);
    data2.push_back(std::move(packet1));

    root.AddData(1400, PacketSize, std::move(data2));

    std::array<std::byte, PacketSize> buffer0 {};
    for (auto& byte : buffer0) {
        byte = std::byte(0);
    }
    auto packet0 = std::make_unique<Protocol::Packet>(1500);
    packet0->SetPayload(buffer0);
    data.push_back(std::move(packet0));

    root.AddData(0, PacketSize, std::move(data));

    auto result1 = root.GetData(0, 1400);

    EXPECT_EQ(result1.spans.size(), 1U);
    auto span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer0.begin(), buffer0.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    result1 = root.GetData(1400, 1400);
    span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer1.begin(), buffer1.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                                                                                    //
    result1 = root.GetData(0, 2800);
    EXPECT_EQ(result1.spans.size(), 2U);

    span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer0.begin(), buffer0.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    span = std::span<const std::byte>(result1.spans[1].data, result1.spans[1].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer1.begin(), buffer1.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

TEST(LeafTest, LeafAddDifferentRangeDataTest3)
{
    constexpr size_t PacketSize = 1400;
    Leaf root("test", std::filesystem::file_type::regular, 5 * PacketSize, nullptr);

    std::array<std::byte, PacketSize> buffer2 {};
    for (auto& byte : buffer2) {
        byte = std::byte(2);
    }
    Protocol::IPacket::List data2;
    auto packet2 = std::make_unique<Protocol::Packet>(1500);
    packet2->SetPayload(buffer2);
    data2.push_back(std::move(packet2));

    root.AddData(2800, PacketSize, std::move(data2));

    std::array<std::byte, PacketSize> buffer0 {};
    for (auto& byte : buffer0) {
        byte = std::byte(0);
    }
    Protocol::IPacket::List data0;
    auto packet0 = std::make_unique<Protocol::Packet>(1500);
    packet0->SetPayload(buffer0);
    data0.push_back(std::move(packet0));

    root.AddData(0, PacketSize, std::move(data0));

    std::array<std::byte, PacketSize> buffer1 {};
    for (auto& byte : buffer1) {
        byte = std::byte(1);
    }
    Protocol::IPacket::List data1;
    auto packet1 = std::make_unique<Protocol::Packet>(1500);
    packet1->SetPayload(buffer1);
    data1.push_back(std::move(packet1));

    root.AddData(1400, PacketSize, std::move(data1));

    auto result1 = root.GetData(0, 1400);

    EXPECT_EQ(result1.spans.size(), 1U);
    auto span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer0.begin(), buffer0.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    result1 = root.GetData(1400, 1400);
    span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer1.begin(), buffer1.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                                                                                    //
    result1 = root.GetData(0, 4200);
    EXPECT_EQ(result1.spans.size(), 3U);

    span = std::span<const std::byte>(result1.spans[0].data, result1.spans[0].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer0.begin(), buffer0.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    span = std::span<const std::byte>(result1.spans[1].data, result1.spans[1].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer1.begin(), buffer1.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    span = std::span<const std::byte>(result1.spans[2].data, result1.spans[2].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer2.begin(), buffer2.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

TEST(LeafTest, LeafAddIntersectionDataTest)
{
    return;
    Leaf root("test", std::filesystem::file_type::regular, 1024L * 1024, nullptr);

    Protocol::IPacket::List data;
    constexpr size_t PacketSize = 1300;
    std::array<std::byte, PacketSize> buffer0 {};
    for (auto& byte : buffer0) {
        byte = std::byte(0);
    }
    auto packet0 = std::make_unique<Protocol::Packet>(1400);
    packet0->SetPayload(buffer0);
    data.push_back(std::move(packet0));

    root.AddData(0, PacketSize, std::move(data));

    Protocol::IPacket::List data2;
    std::array<std::byte, PacketSize> buffer1 {};
    for (auto& byte : buffer1) {
        byte = std::byte(1);
    }
    auto packet1 = std::make_unique<Protocol::Packet>(1400);
    packet1->SetPayload(buffer1);
    data2.push_back(std::move(packet1));

    root.AddData(600, PacketSize, std::move(data2));

    auto result1 = root.GetData(0, 2800);

    EXPECT_EQ(result1.spans.size(), 2U);

    auto span = std::span<const std::byte>(result1.spans[0].data, 600); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer0.begin(), buffer0.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    span = std::span<const std::byte>(result1.spans[1].data, result1.spans[1].size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_THAT(span, ::testing::ElementsAreArray(buffer1.begin(), buffer1.end())); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

TEST(LeafTest, LeafAddIntersectionDataTest2)
{
    constexpr auto OffsetQuarterBlock = static_cast<const size_t>(Leaf::BlockSize / 4);
    constexpr auto PacketSize = static_cast<const size_t>(Leaf::BlockSize / 4);
    Leaf root("test", std::filesystem::file_type::regular, 5 * PacketSize, nullptr);

    constexpr char Value0 = 0;
    auto data = GetTestData(PacketSize, Value0);
    root.AddData(OffsetQuarterBlock, PacketSize, std::move(data));

    constexpr char Value1 = 1;
    Protocol::IPacket::List data1 = GetTestData(PacketSize, Value1);
    root.AddData(2 * OffsetQuarterBlock, PacketSize, std::move(data1));

    auto result1 = root.GetData(0, 2800);
    EXPECT_EQ(result1.spans.size(), 0U);

    auto result2 = root.GetData(OffsetQuarterBlock + 1, 2800);
    EXPECT_EQ(result2.spans.size(), 3U);

    auto result3 = root.GetData(OffsetQuarterBlock, 2800);
    EXPECT_EQ(result3.spans.size(), 2U);

    result1 = root.GetData(0, 2800);
    EXPECT_EQ(result1.spans.size(), 0U);

    result2 = root.GetData(OffsetQuarterBlock + 1, 2800);
    EXPECT_EQ(result2.spans.size(), 3U);

    result3 = root.GetData(OffsetQuarterBlock, 2800);
    EXPECT_EQ(result3.spans.size(), 2U);
    const char* buf = reinterpret_cast<const char*>(result3.spans[0].data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(buf[0], Value0); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_EQ(buf[1], Value0); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    auto result4 = root.GetData(2 * OffsetQuarterBlock, 2800);
    buf = reinterpret_cast<const char*>(result4.spans[0].data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(buf[0], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_EQ(buf[1], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

TEST(LeafTest, LeafAddIntersectionDataTest3)
{
    constexpr auto OffsetEighthBlock = static_cast<const size_t>(Leaf::BlockSize / 8);
    constexpr auto PacketSize = static_cast<const size_t>(Leaf::BlockSize / 8);
    Leaf root("test", std::filesystem::file_type::regular, 2 * PacketSize, nullptr);

    constexpr char Value0 = 0;
    auto data = GetTestData(PacketSize, Value0);
    root.AddData(0, PacketSize, std::move(data));

    constexpr char Value1 = 1;
    Protocol::IPacket::List data1 = GetTestData(PacketSize, Value1);
    root.AddData(OffsetEighthBlock, PacketSize, std::move(data1));

    const auto result1 = root.GetData(0, 2 * PacketSize);
    size_t size = 0;
    for (const auto& span : result1.spans) {
        size += span.size; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    }

    EXPECT_EQ(size, PacketSize * 2);
}

TEST(LeafTest, LeafAddIntersectionDataTest4)
{
    constexpr auto OffsetEighthBlock = static_cast<const size_t>(Leaf::BlockSize / 8);
    constexpr auto PacketSize = static_cast<const size_t>(Leaf::BlockSize / 8);
    Leaf root("test", std::filesystem::file_type::regular, 5 * PacketSize, nullptr);

    constexpr char Value0 = 0;
    auto data = GetTestData(PacketSize, Value0);
    root.AddData(OffsetEighthBlock, PacketSize, std::move(data));

    constexpr char Value1 = 1;
    Protocol::IPacket::List data1 = GetTestData(PacketSize * 2, Value1);
    auto freePackets = root.AddData(0, PacketSize * 2, std::move(data1));

    auto result1 = root.GetData(0, 2 * PacketSize);
    size_t size = 0;
    for (const auto& span : result1.spans) {
        size += span.size; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    }

    EXPECT_EQ(size, PacketSize * 2);

    const char* buf = reinterpret_cast<const char*>(result1.spans[0].data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(buf[0], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_EQ(buf[1], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                               //
    buf = reinterpret_cast<const char*>(result1.spans.back().data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(buf[0], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    size = 0;
    for (auto& packet : freePackets) {
        size += packet->GetPayload().size();
    }

    EXPECT_EQ(size, PacketSize);
}

TEST(LeafTest, LeafGetData2MBTest)
{
    constexpr auto OffsetQuarterBlock = static_cast<const size_t>(Leaf::BlockSize / 4);
    constexpr auto PacketSize = static_cast<const size_t>(Leaf::BlockSize / 4);
    Leaf root("test", std::filesystem::file_type::regular, 5 * PacketSize, nullptr);

    constexpr char Value1 = 1;
    auto data = GetTestData(PacketSize, Value1);
    root.AddData(OffsetQuarterBlock, PacketSize, std::move(data));

    const auto result1 = root.GetData(OffsetQuarterBlock, 2 * PacketSize);
    size_t size = 0;
    for (const auto& span : result1.spans) {
        size += span.size; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    }

    EXPECT_EQ(size, PacketSize);

    constexpr char Value0 = 0;
    Protocol::IPacket::List data1 = GetTestData(PacketSize, Value0);
    const auto freePackets = root.AddData(0, PacketSize, std::move(data1));

    auto result2 = root.GetData(0, 2 * PacketSize);
    size = 0;
    for (const auto& span : result2.spans) {
        size += span.size; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    }

    EXPECT_EQ(size, PacketSize * 2);

    const char* buf = reinterpret_cast<const char*>(result2.spans[0].data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(buf[0], Value0); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_EQ(buf[1], Value0); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                               //
    buf = reinterpret_cast<const char*>(result2.spans.back().data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(buf[0], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    EXPECT_EQ(buf[1], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    EXPECT_EQ(freePackets.size(), 0);

    auto result3 = root.GetData(OffsetQuarterBlock - 1, 2 * PacketSize);
    size = 0;
    for (const auto& span : result3.spans) {
        size += span.size; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    }

    EXPECT_EQ(size, PacketSize + 1);

    buf = reinterpret_cast<const char*>(result3.spans[0].data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(buf[0], Value0); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                               //
    buf = reinterpret_cast<const char*>(result3.spans[1].data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, cppcoreguidelines-pro-bounds-constant-array-index)
    EXPECT_EQ(buf[0], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                               //
    auto result4 = root.GetData(OffsetQuarterBlock + 1, 2 * PacketSize);
    size = 0;
    for (const auto& span : result4.spans) {
        size += span.size; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    }

    EXPECT_EQ(size, PacketSize - 1);

    buf = reinterpret_cast<const char*>(result4.spans[0].data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    EXPECT_EQ(buf[0], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                               //
    buf = reinterpret_cast<const char*>(result4.spans[1].data); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, cppcoreguidelines-pro-bounds-constant-array-index)
    EXPECT_EQ(buf[0], Value1); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

TEST(LeafTest, RemoveChildTest)
{
    Leaf root("test", std::filesystem::file_type::directory, 0, nullptr);
    root.AddChild("file1", std::filesystem::file_type::regular, 100);
    root.AddChild("file2", std::filesystem::file_type::regular, 200);
    EXPECT_EQ(root.GetChildren().size(), 2U);

    root.RemoveChild("file1");
    EXPECT_EQ(root.GetChildren().size(), 1U);
    EXPECT_EQ(root.GetChildren().count("file1"), 0U);
    EXPECT_EQ(root.GetChildren().count("file2"), 1U);

    root.RemoveChild("nonexistent");
    EXPECT_EQ(root.GetChildren().size(), 1U);
}

// Regression: re-pointing an existing client Leaf at a recreated server Leaf
// made the server's nlookup underflow (kernel forgets for the old client inode
// were released on the new server Leaf).
TEST(LeafTest, AddOrReplaceChildReusesLeafForSameServerInode)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& root = tree.GetRoot();

    const Leaf& first = root.AddOrReplaceChild("file", std::filesystem::file_type::regular, 10, 1001);
    const Leaf& second = root.AddOrReplaceChild("file", std::filesystem::file_type::regular, 10, 1001);

    EXPECT_EQ(&first, &second);
    EXPECT_EQ(first.GetServerInode(), 1001U);
    EXPECT_EQ(tree.FindLeafByServerInode(1001).get(), &first);
}

TEST(LeafTest, AddOrReplaceChildReplacesLeafWhenServerInodeChanges)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& root = tree.GetRoot();

    Leaf& stale = root.AddOrReplaceChild("file", std::filesystem::file_type::regular, 10, 1001);
    stale.AddRef(); // the kernel still references the old client inode
    const auto stalePin = stale.shared_from_this();

    const Leaf& fresh = root.AddOrReplaceChild("file", std::filesystem::file_type::regular, 20, 2002);

    EXPECT_NE(&stale, &fresh);
    EXPECT_EQ(stale.GetServerInode(), 1001U); // forgets for the old inode still go to the old server Leaf
    EXPECT_EQ(fresh.GetServerInode(), 2002U);
    EXPECT_EQ(root.FindChild("file").get(), &fresh);
    EXPECT_EQ(tree.FindLeafByServerInode(2002).get(), &fresh);
    EXPECT_EQ(tree.FindLeafByServerInode(1001), nullptr);

    stale.ReleaseRef();
}

// Regression: on the client a Leaf without a server inode is indexed by its own
// address, which can equal the server inode of another Leaf (server inodes are
// server-process addresses). Removing the address-keyed Leaf erased the other
// Leaf's index entry, so replies for its children failed with ENOENT
// (xfstests generic/471: "Failed to create file number 460: 2").
TEST(LeafTest, ServerInodeIndexSurvivesAddressKeyCollision)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& root = tree.GetRoot();

    // Indexed by its own address: it has no server inode.
    const Leaf& local = root.AddChild("local", std::filesystem::file_type::regular, 0);
    const std::uint64_t collidingInode = local.GetServerInode();

    // A directory whose server inode happens to equal that address.
    const Leaf& directory = root.AddOrReplaceChild("dir", std::filesystem::file_type::directory, 0, collidingInode);
    EXPECT_EQ(tree.FindLeafByServerInode(collidingInode).get(), &directory);

    // Removing the address-keyed Leaf must not drop the directory's entry.
    root.RemoveChild("local");
    EXPECT_EQ(tree.FindLeafByServerInode(collidingInode).get(), &directory);
}

// rename moves the Leaf itself, so the client inode (its address) stays valid,
// and replaces what was at the new name.
TEST(LeafTest, MoveChildKeepsLeafAndReplacesTarget)
{
    FileTree tree("/tmp/test_rename_tree", "/tmp/test_rename_tree/cache");
    Leaf& dirA = tree.GetRoot().AddChild("a", std::filesystem::file_type::directory, 0);
    Leaf& dirB = tree.GetRoot().AddChild("b", std::filesystem::file_type::directory, 0);
    const Leaf& file = dirA.AddChild("f", std::filesystem::file_type::regular, 5);
    dirB.AddChild("g", std::filesystem::file_type::regular, 7);

    const auto moved = dirA.MoveChild("f", dirB, "g");

    EXPECT_EQ(moved.get(), &file);
    EXPECT_FALSE(dirA.Find("f").has_value());
    const auto target = dirB.Find("g");
    ASSERT_TRUE(target.has_value());
    EXPECT_EQ(&target->get(), &file); // NOLINT(bugprone-unchecked-optional-access)
    EXPECT_EQ(file.GetName(), "g");
    EXPECT_EQ(file.GetParent(), &dirB);
    EXPECT_EQ(file.GetFullPath(), std::filesystem::path("/tmp/test_rename_tree/b/g"));
    EXPECT_EQ(dirA.MoveChild("missing", dirB, "x"), nullptr);
}

TEST(LeafTest, ExchangeChildrenSwapsLeaves)
{
    FileTree tree("/tmp/test_rename_tree", "/tmp/test_rename_tree/cache");
    Leaf& dir = tree.GetRoot().AddChild("d", std::filesystem::file_type::directory, 0);
    const Leaf& first = dir.AddChild("x", std::filesystem::file_type::regular, 1);
    const Leaf& second = tree.GetRoot().AddChild("y", std::filesystem::file_type::regular, 2);

    dir.ExchangeChildren("x", tree.GetRoot(), "y");

    // Each name now holds the other Leaf.
    const auto atX = dir.Find("x");
    const auto atY = tree.GetRoot().Find("y");
    ASSERT_TRUE(atX.has_value() && atY.has_value());
    EXPECT_EQ(&atX->get(), &second); // NOLINT(bugprone-unchecked-optional-access)
    EXPECT_EQ(&atY->get(), &first); // NOLINT(bugprone-unchecked-optional-access)
    EXPECT_EQ(first.GetParent(), &tree.GetRoot());
    EXPECT_EQ(first.GetFullPath(), std::filesystem::path("/tmp/test_rename_tree/y"));
    EXPECT_EQ(second.GetFullPath(), std::filesystem::path("/tmp/test_rename_tree/d/x"));
}

} // namespace FastTransport::FileSystem

// Regression: the cache file was named by the Leaf's name alone, so files with
// the same name in different directories wrote their blocks into one file and
// read each other's data (xfstests generic/001 with the writeback cache:
// "corruption for big").
TEST(LeafTest, CacheFileIsPerLeafAndRemovedWithIt)
{
    const std::filesystem::path cacheFolder = "/tmp/leaf_cache_path_test";
    std::filesystem::remove_all(cacheFolder);
    std::filesystem::create_directories(cacheFolder);
    FastTransport::FileSystem::FileTree tree("/tmp/test", std::filesystem::path(cacheFolder));
    FastTransport::FileSystem::Leaf& root = tree.GetRoot();

    FastTransport::FileSystem::Leaf& first = root.AddChild("a", std::filesystem::file_type::directory, 0);
    FastTransport::FileSystem::Leaf& second = root.AddChild("b", std::filesystem::file_type::directory, 0);
    FastTransport::FileSystem::Leaf& firstBig = first.AddChild("big", std::filesystem::file_type::regular, 0);
    FastTransport::FileSystem::Leaf& secondBig = second.AddChild("big", std::filesystem::file_type::regular, 0);
    EXPECT_NE(firstBig.GetCachePath(), secondBig.GetCachePath());

    const std::filesystem::path cacheFile = cacheFolder / firstBig.GetCachePath();
    std::ofstream(cacheFile) << "cached";
    ASSERT_TRUE(std::filesystem::exists(cacheFile));
    first.RemoveChild("big");
    EXPECT_FALSE(std::filesystem::exists(cacheFile));

    std::filesystem::remove_all(cacheFolder);
}

// A directory, or a file nobody opened, takes no memory for cached blocks, and what
// the server tells about its size does not change that.
TEST(LeafTest, BlockCacheIsMadeWithTheFirstUseOfTheData)
{
    const auto file = std::make_shared<Leaf>("file", std::filesystem::file_type::regular, 10, nullptr);
    EXPECT_TRUE(file->Resize(3 * Leaf::BlockSize).empty());
    EXPECT_TRUE(file->ReplaceRange(0, 100, 2 * Leaf::BlockSize).empty());
    EXPECT_EQ(file->GetSize(), 2 * Leaf::BlockSize);
    EXPECT_TRUE(file->DropBlocks(0, 1).empty());
    EXPECT_TRUE(file->InvalidateDataCache().empty());
    EXPECT_TRUE(file->GetData(0, 100).spans.empty());
    EXPECT_FALSE(file->IsOnDisk(0, 100));
    EXPECT_FALSE(file->HasPendingWrite(0));
    EXPECT_FALSE(file->TakeStaleFetch(0).has_value());
    EXPECT_FALSE(file->HasBlockCache());

    // Made now, for the size the file has by now.
    EXPECT_TRUE(file->SetInFlight(1));
    EXPECT_TRUE(file->HasBlockCache());
    EXPECT_EQ(file->FinishFetch(), file);
}

// The first thing that happens to the data is a truncate: the bytes past the new end
// are zeros once the file grows again, whatever the server still has there.
TEST(LeafTest, TruncateOfAnUnusedFileIsRemembered)
{
    Leaf file("file", std::filesystem::file_type::regular, 3 * Leaf::BlockSize, nullptr);
    EXPECT_TRUE(file.Truncate(Leaf::BlockSize).empty());
    EXPECT_EQ(file.GetSize(), Leaf::BlockSize);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(0), FastTransport::FileSystem::PieceStatus::NotFound);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(1), FastTransport::FileSystem::PieceStatus::Zero);
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(2), FastTransport::FileSystem::PieceStatus::Zero);
}

// Reading ahead only pays off for a reader that goes through the file in order.
TEST(LeafTest, NoteReadTellsSequentialFromRandomReads)
{
    Leaf file("file", std::filesystem::file_type::regular, 100 * Leaf::BlockSize, nullptr);
    constexpr std::size_t ReadSize = 4096;
    EXPECT_TRUE(file.NoteRead(0, ReadSize));
    EXPECT_TRUE(file.NoteRead(ReadSize, ReadSize));
    // A small gap (the kernel's readahead got ahead of the reads) still counts.
    EXPECT_TRUE(file.NoteRead(3 * ReadSize, ReadSize));
    EXPECT_FALSE(file.NoteRead(50 * Leaf::BlockSize, ReadSize));
    EXPECT_FALSE(file.NoteRead(10 * Leaf::BlockSize, ReadSize));
    EXPECT_TRUE(file.NoteRead((10 * Leaf::BlockSize) + ReadSize, ReadSize));
    // Back to the start of the file: a new pass.
    EXPECT_TRUE(file.NoteRead(0, ReadSize));
}

// The window grows only for a reader that has to wait, once per window, and
// starts again when the reader jumps.
TEST(LeafTest, ReadAheadFollowsTheReader)
{
    Leaf file("file", std::filesystem::file_type::regular, 10000 * Leaf::BlockSize, nullptr);
    constexpr auto Block = static_cast<std::size_t>(Leaf::BlockSize);
    EXPECT_TRUE(file.NoteRead(0, Block));
    EXPECT_EQ(file.GetReadAhead(), Leaf::MinReadAhead);
    // Reads the kernel sent together at the start of the file.
    file.NoteReaderWaits(1);
    file.NoteReaderWaits(Leaf::MinReadAhead - 1);
    EXPECT_EQ(file.GetReadAhead(), Leaf::MinReadAhead);

    file.NoteReaderWaits(Leaf::MinReadAhead);
    file.NoteReaderWaits(Leaf::MinReadAhead + 1);
    EXPECT_EQ(file.GetReadAhead(), 2 * Leaf::MinReadAhead);
    for (std::size_t block = Leaf::MinReadAhead; block < 5000; ++block) {
        file.NoteReaderWaits(block);
    }
    EXPECT_EQ(file.GetReadAhead(), Leaf::MaxReadAhead);

    // Out of order, but not a jump.
    file.NoteRead(5002 * Leaf::BlockSize, Block);
    file.NoteReaderWaits(5002);
    EXPECT_FALSE(file.NoteRead(5000 * Leaf::BlockSize, Block));
    EXPECT_TRUE(file.NoteRead(5001 * Leaf::BlockSize, Block));

    EXPECT_FALSE(file.NoteRead(100 * Leaf::BlockSize, Block));
    EXPECT_EQ(file.GetReadAhead(), Leaf::MinReadAhead);
    file.NoteReaderWaits(100);
    EXPECT_EQ(file.GetReadAhead(), Leaf::MinReadAhead);
}

// Regression: a file removed while the kernel (or the client) still held it was
// not under the root any more, so ~FileTree did not release it: it leaked if the
// last forget never came.
TEST(LeafTest, TreeReleasesRemovedLeavesStillReferenced)
{
    std::weak_ptr<const Leaf> removed;
    std::weak_ptr<const Leaf> inRemovedDirectory;
    std::weak_ptr<const Leaf> forgotten;
    {
        FastTransport::FileSystem::FileTree tree("/tmp/test_removed_leaves", "/tmp/test_removed_leaves/cache");
        auto& root = tree.GetRoot();
        const auto& file = root.AddChild("file", std::filesystem::file_type::regular, 1);
        file.AddRef();
        removed = file.weak_from_this();
        const auto& child = root.AddChild("directory", std::filesystem::file_type::directory, 0).AddChild("child", std::filesystem::file_type::regular, 1);
        child.AddRef();
        inRemovedDirectory = child.weak_from_this();
        const auto& other = root.AddChild("other", std::filesystem::file_type::regular, 1);
        other.AddRef();
        forgotten = other.weak_from_this();

        root.RemoveChild("file");
        root.RemoveChild("directory");
        root.RemoveChild("other");
        EXPECT_FALSE(removed.expired());
        EXPECT_FALSE(inRemovedDirectory.expired());
        other.ReleaseRef();
        EXPECT_TRUE(forgotten.expired());
    }
    EXPECT_TRUE(removed.expired());
    EXPECT_TRUE(inRemovedDirectory.expired());
}

// Regression: a Leaf that outlived its removed directory still pointed to it,
// and GetFullPath read freed memory.
TEST(LeafTest, LeafOutlivesItsRemovedDirectory)
{
    FastTransport::FileSystem::FileTree tree("/tmp/test_lost_parent", "/tmp/test_lost_parent/cache");
    auto& root = tree.GetRoot();
    auto& directory = root.AddChild("directory", std::filesystem::file_type::directory, 0);
    const std::weak_ptr<const Leaf> directoryAlive = directory.weak_from_this();
    // One is held by the kernel, the other by a job.
    const Leaf& looked = directory.AddChild("looked", std::filesystem::file_type::regular, 1);
    looked.AddRef();
    const std::shared_ptr<const Leaf> held = directory.AddChild("held", std::filesystem::file_type::regular, 1).shared_from_this();

    root.RemoveChild("directory");
    ASSERT_TRUE(directoryAlive.expired());

    for (const Leaf* leaf : { &looked, held.get() }) {
        // Only the root has no parent.
        ASSERT_NE(leaf->GetParent(), nullptr);
        EXPECT_TRUE(leaf->IsDetached());
        // Whatever takes the place of the directory, the path is not in it.
        std::error_code error;
        EXPECT_FALSE(std::filesystem::exists(leaf->GetFullPath(), error));
        EXPECT_FALSE(leaf->GetFullPath().native().starts_with("/tmp/test_lost_parent"));
    }

    FastTransport::FileSystem::FileTree moved(std::move(tree));
    EXPECT_NE(looked.GetFullPath(), held->GetFullPath());
    moved.ReleaseReferences(const_cast<Leaf&>(looked), 1); // NOLINT(cppcoreguidelines-pro-type-const-cast)
}

// Regression: what came into a removed directory was tracked like the rest of
// the tree. It went with the directory, and DropUnusedLeaves used what was left.
TEST(LeafTest, RemovedDirectoryTakesInOnlyRemovedLeaves)
{
    using std::filesystem::file_type;
    std::weak_ptr<const Leaf> pinned;
    {
        FastTransport::FileSystem::FileTree tree("/tmp/test_removed_directory", "/tmp/test_removed_directory/cache");
        auto& root = tree.GetRoot();
        auto directory = root.AddChild("directory", file_type::directory, 0).shared_from_this();
        root.AddOrReplaceChild("moved", file_type::directory, 0, 11).AddOrReplaceChild("inside", file_type::regular, 1, 12);
        root.AddOrReplaceChild("exchanged", file_type::regular, 1, 13);
        root.RemoveChild("directory");

        // A listing on its way when the directory was removed, and a rename the
        // server refused.
        const Leaf& listed = directory->AddOrReplaceChild("listed", file_type::regular, 1, 14);
        auto moved = root.MoveChild("moved", *directory, "moved");
        auto exchanged = root.ExchangeChildren("exchanged", *directory, "none").first;
        EXPECT_TRUE(listed.IsDetached());
        EXPECT_TRUE(directory->AddChild("added", file_type::regular, 1).IsDetached());
        ASSERT_NE(moved, nullptr);
        EXPECT_TRUE(moved->IsDetached());
        EXPECT_TRUE(moved->FindChild("inside")->IsDetached());
        ASSERT_NE(exchanged, nullptr);
        EXPECT_TRUE(exchanged->IsDetached());
        listed.AddRef();
        pinned = listed.weak_from_this();

        // Nobody else holds these.
        moved.reset();
        exchanged.reset();
        directory.reset();
        EXPECT_EQ(tree.GetTrackedLeaves(), 0U);
        EXPECT_TRUE(tree.DropUnusedLeaves(std::chrono::steady_clock::now() + std::chrono::hours(24)).empty());
        EXPECT_FALSE(pinned.expired());
    }
    // The last forget never came.
    EXPECT_TRUE(pinned.expired());
}
