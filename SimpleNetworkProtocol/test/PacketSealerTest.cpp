#include "Hkdf.hpp"
#include "Opener.hpp"
#include "ReplayWindow.hpp"
#include "SealedFrame.hpp"
#include "Sealer.hpp"
#include "SessionKeys.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "IPacket.hpp"
#include "Packet.hpp"
#include "PayloadParts.hpp"
#include "PayloadSize.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {

namespace {

    using Bytes = std::vector<std::byte>;

    constexpr std::size_t LargePayload = 8192;
    constexpr std::size_t BlockSize = std::size_t { 128 } * 1024;
    constexpr MessageContext Context { .messageId = 42, .part = 1 };

    Secret MakeSecret(unsigned char first)
    {
        Secret secret {};
        secret.front() = static_cast<std::byte>(first);
        return secret;
    }

    std::shared_ptr<SessionKeys> MakeKeys(CipherType cipher, std::uint64_t first)
    {
        return std::make_shared<SessionKeys>(MakeSecret(1), Direction::ServerToClient, cipher, first);
    }

    std::shared_ptr<SessionKeys> MakeKeys() { return MakeKeys(CipherType::Aes256Gcm, 0); }

    Bytes MakeText(std::size_t size)
    {
        Bytes bytes(size);
        const std::string words = "a text that repeats itself, with a number: ";
        for (std::size_t i = 0; i < size; ++i) {
            const std::size_t line = i / words.size();
            bytes[i] = static_cast<std::byte>(i % words.size() == 0 ? line % 251 : static_cast<unsigned char>(words[i % words.size()]));
        }
        return bytes;
    }

    Bytes MakeNoise(std::size_t size)
    {
        std::mt19937 random(7); // NOLINT(cert-msc32-c, cert-msc51-cpp, bugprone-random-generator-seed): the same each time
        Bytes bytes(size);
        std::ranges::generate(bytes, [&random] { return static_cast<std::byte>(random()); });
        return bytes;
    }

    // `offset`: where the data begins in the first packet.
    IPacket::List ToPackets(std::span<const std::byte> bytes, std::size_t payloadSize, std::size_t offset)
    {
        auto packets = UDPQueue::CreateBuffers(CountPackets(bytes.size() + offset, payloadSize), payloadSize);
        for (auto& packet : packets) {
            const auto part = bytes.first(std::min(bytes.size(), payloadSize - offset));
            std::ranges::copy(part, packet->GetPayloadBuffer().subspan(offset).begin());
            packet->SetPayloadSize(offset + part.size());
            bytes = bytes.subspan(part.size());
            offset = 0;
        }
        return packets;
    }

    PayloadParts AllOf(const IPacket::List& packets, std::size_t offset)
    {
        return { packets, offset, static_cast<std::size_t>(-1) };
    }

    Bytes ToBytes(const PayloadParts& parts)
    {
        Bytes bytes;
        for (const auto part : parts.Get()) {
            bytes.append_range(part);
        }
        return bytes;
    }

    Bytes SealBytes(Sealer& sealer, std::span<const std::byte> plain, const MessageContext& context, Sealer::Acceleration acceleration)
    {
        const auto packets = ToPackets(plain, LargePayload, 0);
        auto free = UDPQueue::CreateBuffers(100, LargePayload);
        const auto sealed = sealer.Seal(AllOf(packets, 0), {}, context, free, acceleration, 0);
        return sealed ? ToBytes(AllOf(*sealed, 0)) : Bytes {};
    }

    std::expected<Bytes, OpenError> OpenBytes(Opener& opener, std::span<const std::byte> sealed, const MessageContext& context)
    {
        constexpr std::size_t Free = 100;
        const auto packets = ToPackets(sealed, DefaultPayloadSize, 0);
        auto free = UDPQueue::CreateBuffers(Free, LargePayload);
        const auto opened = opener.Open(AllOf(packets, 0), context, free);
        if (!opened) {
            EXPECT_EQ(free.size(), Free) << "a packet is missing";
            return std::unexpected(opened.error());
        }
        return ToBytes(AllOf(*opened, 0));
    }

    std::size_t GetFirstFrameSize(std::span<const std::byte> sealed)
    {
        std::uint32_t stored = 0;
        std::ranges::copy(sealed.subspan(sizeof(std::uint64_t), sizeof(stored)), std::as_writable_bytes(std::span(&stored, 1)).begin());
        return stored + FrameHeader::Overhead;
    }

    // Size of the packets, and how strongly to compress.
    class PacketSealerTest : public testing::TestWithParam<std::tuple<std::size_t, int>> {
    };

} // namespace

TEST_P(PacketSealerTest, WhatIsOpenedIsWhatWasSealed)
{
    const auto [payloadSize, accelerationParam] = GetParam();
    const auto acceleration = static_cast<Sealer::Acceleration>(accelerationParam);
    constexpr std::size_t Free = 260;
    constexpr std::size_t Reserved = 12;
    const auto keys = MakeKeys();
    Sealer sealer(keys);
    Opener opener(keys);
    auto free = UDPQueue::CreateBuffers(Free, payloadSize);

    for (const std::size_t size : { std::size_t { 0 }, std::size_t { 1 }, std::size_t { 255 }, std::size_t { 4096 }, payloadSize, payloadSize + 1, FrameHeader::MaxPlainSize - 1, BlockSize, BlockSize + 77 }) {
        for (const auto& bytes : { MakeText(size), MakeNoise(size) }) {
            for (const std::size_t offset : { std::size_t { 0 }, std::size_t { 100 } }) {
                const auto plain = ToPackets(bytes, payloadSize, offset);
                const auto needed = Sealer::CountPackets(AllOf(plain, offset), {}, payloadSize, Reserved);
                auto sealed = sealer.Seal(AllOf(plain, offset), {}, Context, free, acceleration, Reserved);
                ASSERT_TRUE(sealed) << size;
                EXPECT_LE(sealed->size(), needed);
                EXPECT_EQ(free.size() + sealed->size(), Free);
                EXPECT_EQ(ToBytes(AllOf(plain, offset)), bytes) << "others may read it";

                auto opened = opener.Open(AllOf(*sealed, Reserved), Context, free);
                ASSERT_TRUE(opened) << size;
                EXPECT_EQ(opened->size(), std::max<std::size_t>(CountPackets(size, payloadSize), 1));
                EXPECT_EQ(ToBytes(AllOf(*opened, 0)), bytes) << size;

                free.splice(std::move(*sealed));
                free.splice(std::move(*opened));
                ASSERT_EQ(free.size(), Free);
            }
        }
    }
}

// A message has its fields in one packet, its data in others, and maybe fields again.
TEST_P(PacketSealerTest, PacketsEndWhereTheyDid)
{
    const auto [payloadSize, accelerationParam] = GetParam();
    const auto keys = MakeKeys();
    Sealer sealer(keys);
    Opener opener(keys);
    const std::size_t full = payloadSize;
    for (const std::vector<std::size_t>& sizes : { std::vector<std::size_t> { 20, full, full, 700 }, { 20, 30, 40 }, { full, 5, full }, { full - 1, full, full }, { 20, 0, 0, 30 }, { full, 0, 30 }, { 50, full, full, full, full, full, full, full, full, 1, full, 12 } }) {
        auto plain = UDPQueue::CreateBuffers(sizes.size(), payloadSize);
        std::vector<std::size_t> ends;
        std::size_t position = 0;
        auto size = sizes.begin();
        for (auto& packet : plain) {
            packet->SetPayloadSize(*size);
            std::ranges::fill(packet->GetPayload(), static_cast<std::byte>(size - sizes.begin() + 1));
            position += *size;
            if (*size < full && size + 1 != sizes.end()) {
                ends.push_back(position);
            }
            ++size;
        }
        auto free = UDPQueue::CreateBuffers(100, payloadSize);
        const auto sealed = sealer.Seal(AllOf(plain, 0), ends, Context, free, static_cast<Sealer::Acceleration>(accelerationParam), 12);
        ASSERT_TRUE(sealed);
        const auto info = Opener::Inspect(AllOf(*sealed, 12), payloadSize);
        ASSERT_TRUE(info);
        EXPECT_EQ(info->packets, sizes.size());
        const auto opened = opener.Open(AllOf(*sealed, 12), Context, free);
        ASSERT_TRUE(opened);
        std::vector<std::size_t> openedSizes;
        for (const auto& packet : *opened) {
            openedSizes.push_back(packet->GetPayload().size());
        }
        EXPECT_EQ(openedSizes, sizes);
        EXPECT_EQ(ToBytes(AllOf(*opened, 0)), ToBytes(AllOf(plain, 0)));
    }
}

INSTANTIATE_TEST_SUITE_P(Sizes, PacketSealerTest, testing::Combine(testing::Values(DefaultPayloadSize, LargePayload, LargestPayloadSize), testing::Values(0, 1, 32)));

TEST(PacketSealerTest, TextGetsSmallerAndNoiseHardlyLarger)
{
    Sealer sealer(MakeKeys());
    EXPECT_LT(SealBytes(sealer, MakeText(BlockSize), Context, 1).size(), BlockSize / 2);
    constexpr std::size_t Frames = BlockSize / LargePayload;
    EXPECT_EQ(SealBytes(sealer, MakeNoise(BlockSize), Context, 1).size(), BlockSize + (Frames * FrameHeader::Overhead));
    EXPECT_EQ(SealBytes(sealer, MakeText(BlockSize), Context, Sealer::NoCompression).size(), BlockSize + (Frames * FrameHeader::Overhead));
}

TEST(PacketSealerTest, TheDataCannotBeSeen)
{
    Sealer sealer(MakeKeys());
    const auto plain = MakeText(LargePayload);
    const auto sealed = SealBytes(sealer, plain, Context, Sealer::NoCompression);
    EXPECT_TRUE(std::ranges::search(sealed, std::span(plain).first(16)).empty());
    EXPECT_NE(sealed, SealBytes(sealer, plain, Context, Sealer::NoCompression)) << "one key and number for two frames";
}

// Whatever byte somebody changes: the number, a size, the data or the tag.
TEST(PacketSealerTest, AChangedByteIsNoticed)
{
    const auto keys = MakeKeys();
    Sealer sealer(keys);
    Opener opener(keys);
    for (const auto acceleration : { Sealer::NoCompression, Sealer::Acceleration { 1 } }) {
        const auto sealed = SealBytes(sealer, MakeText(600), Context, acceleration);
        ASSERT_TRUE(OpenBytes(opener, sealed, Context));
        for (std::size_t i = 0; i < sealed.size(); ++i) {
            auto changed = sealed;
            changed[i] ^= std::byte { 1 };
            EXPECT_FALSE(OpenBytes(opener, changed, Context)) << i;
        }
    }
}

TEST(PacketSealerTest, CutDataIsNoticed)
{
    const auto keys = MakeKeys();
    Sealer sealer(keys);
    Opener opener(keys);
    const auto sealed = SealBytes(sealer, MakeText(BlockSize), Context, 1);
    for (const std::size_t size : { std::size_t { 0 }, std::size_t { 1 }, FrameHeader::Size, FrameHeader::Overhead, sealed.size() / 2, sealed.size() - 1 }) {
        EXPECT_EQ(OpenBytes(opener, std::span(sealed).first(size), Context), std::unexpected(OpenError::Malformed)) << size;
    }
    // Here all frames that are left are whole.
    const std::size_t frame = GetFirstFrameSize(sealed);
    ASSERT_LT(frame, sealed.size());
    EXPECT_EQ(OpenBytes(opener, std::span(sealed).first(frame), Context), std::unexpected(OpenError::Forged));
    EXPECT_EQ(OpenBytes(opener, std::span(sealed).subspan(frame), Context), std::unexpected(OpenError::Forged));
}

TEST(PacketSealerTest, DataOpensOnlyInItsPlaceAndWithItsKey)
{
    const auto keys = MakeKeys();
    Sealer sealer(keys);
    const auto sealed = SealBytes(sealer, MakeText(5000), Context, 1);

    Opener opener(keys);
    EXPECT_EQ(OpenBytes(opener, sealed, { .messageId = Context.messageId + 1, .part = Context.part }), std::unexpected(OpenError::Forged));
    EXPECT_EQ(OpenBytes(opener, sealed, { .messageId = Context.messageId, .part = Context.part + 1 }), std::unexpected(OpenError::Forged));

    Opener otherSecret(std::make_shared<SessionKeys>(MakeSecret(2), Direction::ServerToClient, CipherType::Aes256Gcm, 0));
    EXPECT_EQ(OpenBytes(otherSecret, sealed, Context), std::unexpected(OpenError::Forged));
    Opener otherDirection(std::make_shared<SessionKeys>(MakeSecret(1), Direction::ClientToServer, CipherType::Aes256Gcm, 0));
    EXPECT_EQ(OpenBytes(otherDirection, sealed, Context), std::unexpected(OpenError::Forged)) << "sent back to the one who made it";

    EXPECT_TRUE(OpenBytes(opener, sealed, Context)) << "it works again after an error";
}

TEST(PacketSealerTest, AnyBytesMayCome)
{
    Opener opener(MakeKeys());
    std::mt19937 random(3); // NOLINT(cert-msc32-c, cert-msc51-cpp, bugprone-random-generator-seed): the same each time
    for (std::size_t round = 0; round < 300; ++round) {
        Bytes bytes(random() % 200);
        // Small numbers: some of the sizes should look right.
        std::ranges::generate(bytes, [&random] { return static_cast<std::byte>(random() % 4 == 0 ? random() % 40 : 0); });
        EXPECT_FALSE(OpenBytes(opener, bytes, Context));
    }
}

TEST(PacketSealerTest, TooFewPacketsAreGivenBack)
{
    const auto keys = MakeKeys();
    Sealer sealer(keys);
    Opener opener(keys);
    const auto bytes = MakeText(BlockSize);
    const auto plain = ToPackets(bytes, LargePayload, 0);
    const std::size_t needed = Sealer::CountPackets(AllOf(plain, 0), {}, LargePayload, 0);
    auto none = IPacket::List();
    EXPECT_FALSE(sealer.Seal(AllOf(plain, 0), {}, Context, none, 1, 0));
    auto free = UDPQueue::CreateBuffers(needed - 1, LargePayload);
    EXPECT_FALSE(sealer.Seal(AllOf(plain, 0), {}, Context, free, 1, 0));
    EXPECT_EQ(free.size(), needed - 1);
    free.splice(UDPQueue::CreateBuffers(1, LargePayload));
    const auto sealed = sealer.Seal(AllOf(plain, 0), {}, Context, free, 1, 0);
    ASSERT_TRUE(sealed);

    auto few = UDPQueue::CreateBuffers((BlockSize / LargePayload) - 1, LargePayload);
    const auto opened = opener.Open(AllOf(*sealed, 0), Context, few);
    ASSERT_FALSE(opened);
    EXPECT_EQ(opened.error(), OpenError::NotEnoughPackets);
    EXPECT_EQ(few.size(), (BlockSize / LargePayload) - 1);
    few.splice(UDPQueue::CreateBuffers(1, LargePayload));
    EXPECT_TRUE(opener.Open(AllOf(*sealed, 0), Context, few));
}

// The project's rule: packets are created only at start.
TEST(PacketSealerTest, NoPacketIsCreatedOrDestroyed)
{
    const auto keys = MakeKeys();
    Sealer sealer(keys);
    Opener opener(keys);
    const auto plain = ToPackets(MakeText(BlockSize), LargePayload, 0);
    auto free = UDPQueue::CreateBuffers(60, LargePayload);
    const auto created = Packet::GetCreatedCount();
    const auto destroyed = Packet::GetDestroyedCount();
    const auto sealed = sealer.Seal(AllOf(plain, 0), {}, Context, free, 1, 0);
    ASSERT_TRUE(sealed);
    EXPECT_TRUE(opener.Open(AllOf(*sealed, 0), { .messageId = 1, .part = 0 }, free).error() == OpenError::Forged);
    const auto opened = opener.Open(AllOf(*sealed, 0), Context, free);
    ASSERT_TRUE(opened);
    EXPECT_EQ(Packet::GetCreatedCount(), created);
    EXPECT_EQ(Packet::GetDestroyedCount(), destroyed);
}

// Within one message, too.
TEST(PacketSealerTest, TheKeyChangesAfterManyFrames)
{
    for (const auto cipher : { CipherType::Aes256Gcm, CipherType::Aes128Gcm }) {
        const auto keys = MakeKeys(cipher, SessionKeys::FramesPerKey - 3);
        EXPECT_NE(keys->MakeKey(0), keys->MakeKey(1));
        Sealer sealer(keys);
        Opener opener(keys);
        const auto bytes = MakeText(BlockSize);
        const auto before = SealBytes(sealer, bytes, Context, 1);
        const auto after = SealBytes(sealer, bytes, Context, 1);
        EXPECT_EQ(OpenBytes(opener, after, Context), bytes);
        EXPECT_EQ(OpenBytes(opener, before, Context), bytes) << "one that was overtaken";
    }
}

TEST(PacketSealerTest, ThreadsWithTheSameKeysNeverShareANumber)
{
    constexpr std::size_t Threads = 4;
    constexpr std::size_t Messages = 20;
    const auto keys = MakeKeys();
    const auto bytes = MakeText(BlockSize);
    std::array<std::vector<Bytes>, Threads> sealed;
    {
        std::vector<std::jthread> threads;
        threads.reserve(Threads);
        for (auto& mine : sealed) {
            threads.emplace_back([&] {
                Sealer sealer(keys);
                for (std::size_t i = 0; i < Messages; ++i) {
                    mine.push_back(SealBytes(sealer, bytes, Context, 1));
                }
            });
        }
    }
    ReplayWindow window;
    Opener opener(keys);
    for (const auto& mine : sealed) {
        for (const auto& message : mine) {
            const auto packets = ToPackets(message, DefaultPayloadSize, 0);
            const auto info = Opener::Inspect(AllOf(packets, 0), LargePayload);
            ASSERT_TRUE(info);
            EXPECT_EQ(info->plainSize, BlockSize);
            EXPECT_TRUE(window.Accept(info->firstNumber, info->frames));
            EXPECT_FALSE(window.Accept(info->firstNumber, info->frames)) << "sent again by somebody";
            EXPECT_EQ(OpenBytes(opener, message, Context), bytes);
        }
    }
}

TEST(ReplayWindowTest, ANumberIsAcceptedOnce)
{
    ReplayWindow window;
    EXPECT_TRUE(window.Accept(10, 5));
    EXPECT_FALSE(window.Accept(14, 1));
    EXPECT_FALSE(window.Accept(8, 3)) << "10 is among them";
    EXPECT_TRUE(window.Accept(8, 2)) << "refused numbers are not remembered";
    EXPECT_TRUE(window.Accept(15, 1));
    EXPECT_FALSE(window.Accept(15, 1));
    EXPECT_FALSE(window.Accept(20, 0));
}

TEST(ReplayWindowTest, OldNumbersAreRefusedAndTheirPlacesFree)
{
    ReplayWindow window;
    EXPECT_TRUE(window.Accept(0, 10));
    EXPECT_TRUE(window.Accept(ReplayWindow::Size, 5));
    EXPECT_FALSE(window.Accept(2, 1));
    EXPECT_FALSE(window.Accept(4, 1)) << "too old";
    EXPECT_FALSE(window.Accept(5, 1)) << "seen, and just young enough";
    EXPECT_TRUE(window.Accept(10, 1)) << "late, but new";
    EXPECT_TRUE(window.Accept(ReplayWindow::Size + 5, 5)) << "in the places of 5 to 9";

    constexpr std::uint64_t Far = ReplayWindow::Size * 10;
    EXPECT_TRUE(window.Accept(Far, 1));
    EXPECT_FALSE(window.Accept(Far, 1));
    EXPECT_TRUE(window.Accept(Far - ReplayWindow::Size + 1, 1));
    EXPECT_FALSE(window.Accept(Far - ReplayWindow::Size, 1));
    EXPECT_FALSE(window.Accept(static_cast<std::uint64_t>(-1), 2)) << "past the last number there is";
}

} // namespace FastTransport::Protocol
