#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <memory>
#include <span>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#ifdef __linux__
#include <sys/mman.h>
#endif

#include "FreePackets.hpp"
#include "IPacket.hpp"
#include "PacketMemory.hpp"
#include "PayloadSize.hpp"
#include "SendPool.hpp"
#include "UDPQueue.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {

namespace {

    constexpr std::size_t PagePayload = 8192;

#ifdef __linux__
    // How many of the pages with the payloads are in memory. Touches none.
    std::size_t CountPages(IPacket::List& packets)
    {
        std::size_t count = 0;
        for (auto& packet : packets) {
            const auto payload = packet->GetPayloadBuffer();
            const auto inPage = reinterpret_cast<std::uintptr_t>(payload.data()) % PageSize; // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            std::array<unsigned char, 4> pages {};
            EXPECT_EQ(mincore(std::prev(payload.data(), static_cast<std::ptrdiff_t>(inPage)), inPage + payload.size(), pages.data()), 0);
            for (const auto page : pages) {
                count += page & 1U;
            }
        }
        return count;
    }
#endif

    void Fill(IPacket::List& packets, std::byte value)
    {
        for (auto& packet : packets) {
            std::memset(packet->GetPayloadBuffer().data(), static_cast<int>(value), packet->GetCapacity());
        }
    }

    // Until nothing is left to do for what was unused before `now`.
    void ReleaseAll(FreePackets& packets, FreePackets::Clock::time_point now)
    {
        for (int i = 0; i < 1000; i++) {
            packets.ReleaseUnused(now);
        }
    }

    class FreePacketsTest : public testing::TestWithParam<std::size_t> { };

} // namespace

INSTANTIATE_TEST_SUITE_P(PacketSizes, FreePacketsTest, testing::Values(DefaultPayloadSize, PagePayload));

#ifdef __linux__
TEST_P(FreePacketsTest, TakeNoMemoryBeforeUse)
{
    SendPool pool;
    pool.GiveBack(UDPQueue::CreateBuffers(1000, GetParam()));

    IPacket::List packets = pool.TakeAll();

    EXPECT_EQ(packets.size(), 1000U);
    EXPECT_EQ(CountPages(packets), 0U);
    EXPECT_EQ(packets.front()->GetPayload().size(), GetParam());
}

TEST_P(FreePacketsTest, UnusedGiveTheirMemoryBack)
{
    const std::size_t kept = FreePackets::KeptBytes / GetParam();
    const std::size_t count = kept * 2;
    FreePackets free;
    IPacket::List packets = UDPQueue::CreateBuffers(count, GetParam());
    Fill(packets, std::byte { 1 });
    const std::size_t full = CountPages(packets);
    free.GiveBack(std::move(packets));

    const FreePackets::Clock::time_point start {};
    free.ReleaseUnused(start);
    ReleaseAll(free, start + FreePackets::Unused - 1s);
    packets = free.TakeAll();
    EXPECT_EQ(CountPages(packets), full) << "too early";
    free.GiveBack(std::move(packets));

    // Somebody needed all in this minute, but not in the next one.
    ReleaseAll(free, start + FreePackets::Unused);
    ReleaseAll(free, start + (2 * FreePackets::Unused));
    EXPECT_EQ(free.Count(), count);
    packets = free.TakeAll();
    EXPECT_EQ(packets.size(), count);
    EXPECT_LT(CountPages(packets), full * 11 / 20);
    EXPECT_GE(CountPages(packets), full * 9 / 20);
}
#endif

TEST_P(FreePacketsTest, UsedOnesComeBeforeReleasedOnes)
{
    const std::size_t kept = FreePackets::KeptBytes / GetParam();
    FreePackets free;
    IPacket::List packets = UDPQueue::CreateBuffers(kept * 2, GetParam());
    Fill(packets, std::byte { 1 });
    for (auto& packet : packets) {
        packet->SetWholePayload();
    }
    free.GiveBack(std::move(packets));
    free.ReleaseUnused({});
    ReleaseAll(free, FreePackets::Clock::time_point {} + FreePackets::Unused);

    packets = free.Take(kept);
    EXPECT_EQ(packets.size(), kept);
    for (auto& packet : packets) {
        ASSERT_EQ(packet->GetPayloadBuffer().front(), std::byte { 1 });
    }

    // A released one is as good as another.
    IPacket::List others = free.WaitAndTake({}, 1, kept * 2, 0, 1ms);
    EXPECT_EQ(others.size(), kept);
    Fill(others, std::byte { 2 });
    for (auto& packet : others) {
        EXPECT_EQ(packet->GetPayload().size(), GetParam());
    }
    for (auto& packet : packets) {
        ASSERT_EQ(packet->GetPayloadBuffer().back(), std::byte { 1 });
    }
}

// Packets share pages: one that is used must keep its data while those beside it go.
TEST(PacketMemoryTest, ReleaseLeavesTheNeighbours)
{
    constexpr std::size_t Threads = 4;
    constexpr std::size_t Packets = 64;
    PacketMemory memory(Packets, DefaultPayloadSize);
    std::atomic<std::size_t> wrong { 0 };
    std::vector<std::jthread> threads;
    threads.reserve(Threads);
    for (std::size_t number = 0; number < Threads; number++) {
        threads.emplace_back([&, number] {
            for (int round = 0; round < 2000; round++) {
                for (std::size_t index = number; index < Packets; index += Threads) {
                    const auto bytes = memory.Get(index);
                    const auto value = static_cast<std::byte>(round + 1);
                    bytes.front() = value;
                    bytes.back() = value;
                    std::this_thread::yield();
                    wrong += bytes.front() != value || bytes.back() != value ? 1 : 0;
                    memory.Release(index);
                    memory.Claim(index);
                }
            }
        });
    }
    threads.clear();
    EXPECT_EQ(wrong, 0U);
}

// While some go back to the system, others are taken and written.
TEST(FreePacketsConcurrencyTest, NoneIsLostAndNoDataDisappears)
{
    constexpr int Users = 3;
    const std::size_t count = FreePackets::KeptBytes / DefaultPayloadSize * 2;
    FreePackets free;
    free.GiveBack(UDPQueue::CreateBuffers(count, DefaultPayloadSize));
    std::atomic<std::size_t> wrong { 0 };
    {
        const std::jthread releases([&free](const std::stop_token& stop) {
            FreePackets::Clock::time_point now {};
            while (!stop.stop_requested()) {
                now += 1s;
                free.ReleaseUnused(now);
            }
        });
        std::vector<std::jthread> users;
        users.reserve(Users);
        for (int user = 1; user <= Users; user++) {
            users.emplace_back([&, user] {
                for (int round = 0; round < 60; round++) {
                    IPacket::List packets = free.Take(round % 10 == 0 ? count / 3 : 100);
                    for (auto& packet : packets) {
                        packet->GetPayloadBuffer().front() = static_cast<std::byte>(user);
                        packet->GetPayloadBuffer().back() = static_cast<std::byte>(user);
                    }
                    for (auto& packet : packets) {
                        wrong += packet->GetPayloadBuffer().front() != static_cast<std::byte>(user) || packet->GetPayloadBuffer().back() != static_cast<std::byte>(user) ? 1 : 0;
                    }
                    free.GiveBack(std::move(packets));
                }
            });
        }
    }
    EXPECT_EQ(wrong, 0U);
    EXPECT_EQ(free.Count(), count);
}

} // namespace FastTransport::Protocol
