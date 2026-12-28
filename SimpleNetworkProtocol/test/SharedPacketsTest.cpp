#include "SharedPackets.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <memory>
#include <span>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "PayloadParts.hpp"
#include "SendPool.hpp"
#include "SharedData.hpp"
#include "UDPQueue.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {

namespace {

    std::vector<std::byte> Bytes(std::size_t size)
    {
        std::vector<std::byte> bytes(size);
        for (std::size_t i = 0; i < size; ++i) {
            bytes[i] = static_cast<std::byte>(i % 251);
        }
        return bytes;
    }

    // As InFlightQueue gives them back: in any order.
    IPacket::List Reversed(IPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        IPacket::List result;
        while (!packets.empty()) {
            result.push_back(std::move(packets.back()));
            packets.pop_back();
        }
        return result;
    }

} // namespace

TEST(SharedPacketsTest, PacketsAreFreeWhenTheConnectionAndTheReadersAreDone)
{
    const auto pool = std::make_shared<SendPool>();
    pool->GiveBack(FastTransport::Test::CreateBuffers(6));
    for (const bool readersLast : { true, false }) {
        auto message = pool->Take({}, 4, 4, 0, 0ms);
        ASSERT_EQ(message.size(), 4U);
        auto reader = pool->Share(message, 100, 5000);
        auto other = reader;
        EXPECT_EQ(reader->GetData().Size(), 5000U);
        reader.reset();
        if (readersLast) {
            pool->GiveBack(std::move(message));
            EXPECT_EQ(pool->CountFree(), 2U) << "somebody still reads them";
            other.reset();
        } else {
            other.reset();
            EXPECT_EQ(pool->CountFree(), 2U) << "they are being sent";
            pool->GiveBack(std::move(message));
        }
        EXPECT_EQ(pool->CountFree(), 6U);
    }
}

TEST(SharedPacketsTest, MessageIsSentAgainInItsOrder)
{
    const auto pool = std::make_shared<SendPool>();
    auto message = FastTransport::Test::CreateBuffers(50);
    std::vector<const IPacket*> order;
    for (const auto& packet : message) {
        order.push_back(packet.get());
    }
    auto shared = pool->Share(message, 0, 10);
    for (int time = 0; time < 2; ++time) {
        std::jthread connection([&] {
            std::this_thread::sleep_for(20ms);
            auto first = message.TryGenerate(20);
            pool->GiveBack(Reversed(std::move(message)));
            std::this_thread::sleep_for(20ms);
            pool->GiveBack(std::move(first));
        });
        auto again = SharedPackets::TakeAgain(shared, {});
        connection.join();
        ASSERT_EQ(again.size(), order.size());
        EXPECT_TRUE(std::equal(again.begin(), again.end(), order.begin(), [](const auto& packet, const auto* expected) { return packet.get() == expected; }));
        message = std::move(again);
    }
    std::stop_source stop; // NOLINT(misc-const-correctness): it stops
    stop.request_stop();
    EXPECT_TRUE(SharedPackets::TakeAgain(shared, stop.get_token()).empty()) << "they are away";
    shared.reset();
    EXPECT_EQ(pool->CountFree(), 0U);
    pool->GiveBack(std::move(message));
    EXPECT_EQ(pool->CountFree(), order.size());
}

// It used to take the ones that had been free the longest, and those had left the CPU's cache.
TEST(SharedPacketsTest, PacketsUsedLastAreTakenFirst)
{
    const auto pool = std::make_shared<SendPool>();
    pool->GiveBack(FastTransport::Test::CreateBuffers(100));
    auto message = pool->Take({}, 5, 5, 0, 0ms);
    std::vector<const IPacket*> used;
    for (const auto& packet : message) {
        used.push_back(packet.get());
    }
    pool->GiveBack(std::move(message));
    message = pool->Take({}, 5, 5, 0, 0ms);
    ASSERT_EQ(message.size(), used.size());
    EXPECT_TRUE(std::equal(message.begin(), message.end(), used.begin(), [](const auto& packet, const auto* expected) { return packet.get() == expected; }));
    EXPECT_EQ(pool->CountFree(), 95U);
}

// The packets of the writes leave some for what brings them back.
TEST(SharedPacketsTest, PoolKeepsTheReserve)
{
    const auto pool = std::make_shared<SendPool>();
    pool->GiveBack(FastTransport::Test::CreateBuffers(10));
    EXPECT_TRUE(pool->Take({}, 7, 7, 4, 1ms).empty());
    auto packets = pool->Take({}, 1, 100, 4, 1ms);
    EXPECT_EQ(packets.size(), 6U);
    EXPECT_TRUE(pool->Take({}, 1, 1, 4, 1ms).empty());
    EXPECT_EQ(pool->Take({}, 1, 1, 0, 1ms).size(), 1U);
    const std::jthread connection([&] {
        std::this_thread::sleep_for(20ms);
        pool->GiveBack(std::move(packets));
    });
    EXPECT_EQ(pool->Take({}, 5, 5, 4, 10s).size(), 5U) << "comes as soon as there are enough";
}

// The data may be in the packets before the fields that go ahead of it: the
// message is the same as if it was copied into it, and it is read in place.
TEST(SharedPacketsTest, DataStaysWhereItIs)
{
    constexpr std::size_t Offset = MessageWriter::HeaderSize + (2 * sizeof(std::size_t));
    for (const std::size_t size : { std::size_t { 0 }, std::size_t { 1 }, FastTransport::Test::PayloadSize() - Offset, FastTransport::Test::PayloadSize() - Offset + 1, (3 * FastTransport::Test::PayloadSize()) - Offset, std::size_t { 5000 } }) {
        const auto bytes = Bytes(size);
        MessageWriter copied(FastTransport::Test::CreateBuffers(6));
        copied << std::size_t { 7 } << std::span<const std::byte>(bytes);

        auto packets = FastTransport::Test::MakeFreePackets(((Offset + size + FastTransport::Test::PayloadSize() - 1) / FastTransport::Test::PayloadSize()));
        std::span<const std::byte> left(bytes);
        std::size_t offset = Offset;
        for (auto& packet : packets) {
            const auto payload = packet->GetPayload().subspan(std::exchange(offset, 0));
            const auto part = left.first(std::min(left.size(), payload.size()));
            std::ranges::copy(part, payload.begin());
            left = left.subspan(part.size());
        }
        const std::size_t count = packets.size();
        MessageWriter accepted(std::move(packets));
        accepted << std::size_t { 7 } << size;
        accepted.Accept(Offset, size);
        EXPECT_EQ(accepted.CopyWritten(), copied.CopyWritten()) << size;

        auto message = accepted.GetWritedPackets();
        EXPECT_EQ(message.size(), count) << "all of them were needed";
        MessageReader reader(std::move(message));
        std::size_t field = 0;
        reader >> field;
        EXPECT_EQ(field, 7U);
        const auto parts = reader.ReadParts();
        EXPECT_EQ(FastTransport::Test::ToVector(parts), bytes) << size;
        EXPECT_EQ(parts.Get().size(), size == 0 ? 0 : count);
    }
}

TEST(SharedPacketsTest, ReaderDoesNotLeaveTheMessage)
{
    MessageWriter writer(FastTransport::Test::CreateBuffers(2));
    writer << std::size_t { 1'000'000 };
    MessageReader reader(writer.GetWritedPackets());
    EXPECT_LT(reader.ReadParts().Size(), FastTransport::Test::PayloadSize());
}

TEST(SharedPacketsTest, PartsOfParts)
{
    const auto bytes = Bytes(100);
    PayloadParts parts;
    for (const auto [begin, size] : { std::pair { 0, 10 }, { 10, 0 }, { 10, 50 }, { 60, 40 } }) {
        parts.Add(std::span(bytes).subspan(static_cast<std::size_t>(begin), static_cast<std::size_t>(size)));
    }
    EXPECT_EQ(parts.Size(), 100U);
    for (std::size_t begin = 0; begin <= 100; ++begin) {
        for (std::size_t size = 0; begin + size <= 100; ++size) {
            const auto part = parts.Sub(begin, size);
            EXPECT_EQ(part.Size(), size);
            EXPECT_TRUE(std::ranges::equal(FastTransport::Test::ToVector(part), std::span(bytes).subspan(begin, size)));
        }
    }
    EXPECT_EQ(parts.Sub(90, 50).Size(), 10U);
}

} // namespace FastTransport::Protocol
