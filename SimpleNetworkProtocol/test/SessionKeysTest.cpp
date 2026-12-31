#include "SessionKeys.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "FrameKey.hpp"
#include "Hkdf.hpp"
#include "IPacket.hpp"
#include "Opener.hpp"
#include "PayloadParts.hpp"
#include "ReplayWindow.hpp"
#include "SealedFrame.hpp"
#include "Sealer.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {

namespace {
    constexpr std::size_t PayloadSize = 8192;
    constexpr std::size_t MessagePackets = 6;
    constexpr MessageContext Context { .messageId = 42, .part = 0 };
    constexpr Secret SessionSecret { std::byte { 1 } };

    std::shared_ptr<SentKeys> MakeSent(CipherType cipher, std::uint64_t first) { return std::make_shared<SentKeys>(SessionSecret, Direction::ServerToClient, cipher, first); }
    std::shared_ptr<SentKeys> MakeSent(std::uint64_t first) { return MakeSent(CipherType::Aes256Gcm, first); }
    ReceivedKeys MakeReceived(std::uint64_t first) { return { SessionSecret, Direction::ServerToClient, CipherType::Aes256Gcm, first }; }

    PayloadParts AllOf(const IPacket::List& packets) { return { packets, 0, static_cast<std::size_t>(-1) }; }

    IPacket::List MakePlain(std::byte value)
    {
        auto packets = UDPQueue::CreateBuffers(MessagePackets, PayloadSize);
        for (auto& packet : packets) {
            packet->SetPayloadSize(PayloadSize);
            std::ranges::fill(packet->GetPayload(), value);
        }
        return packets;
    }

    // As many frames as packets.
    IPacket::List SealMessage(Sealer& sealer, std::byte value)
    {
        auto free = UDPQueue::CreateBuffers(MessagePackets + 1, PayloadSize);
        auto sealed = sealer.Seal(AllOf(MakePlain(value)), {}, Context, free, Sealer::NoCompression, 0);
        return sealed ? std::move(*sealed) : IPacket::List();
    }

    std::optional<FrameKeys> AcceptMessage(ReceivedKeys& keys, const IPacket::List& sealed)
    {
        const auto info = Opener::Inspect(AllOf(sealed), PayloadSize);
        return info ? keys.Accept(info->firstNumber, info->frames) : std::nullopt;
    }

    bool OpensTo(const IPacket::List& sealed, const std::optional<FrameKeys>& keys, std::byte value)
    {
        auto free = UDPQueue::CreateBuffers(MessagePackets, PayloadSize);
        Opener opener;
        const auto opened = keys ? opener.Open(AllOf(sealed), *keys, Context, free) : std::unexpected(OpenError::Forged);
        return opened && opened->size() == MessagePackets
            && std::ranges::all_of(*opened, [value](const auto& packet) { return std::ranges::all_of(packet->GetPayload(), [value](std::byte byte) { return byte == value; }); });
    }
} // namespace

// Within a message, too. The second change needs a secret that comes from the first.
TEST(SessionKeysTest, MessagesOpenWhileTheKeyChanges)
{
    for (const auto cipher : { CipherType::Aes256Gcm, CipherType::Aes128Gcm }) {
        const auto sent = MakeSent(cipher, 0);
        Sealer sealer(sent);
        ReceivedKeys received(SessionSecret, Direction::ServerToClient, cipher, 0);
        for (std::uint64_t change = 1; change <= 3; ++change) {
            // All but the last few numbers of this key.
            const std::uint64_t used = change == 1 ? 0 : (2 * MessagePackets) - 3;
            const auto skipped = sent->Take(FrameKey::Frames - 3 - used);
            const auto before = SealMessage(sealer, std::byte { 1 });
            const auto after = SealMessage(sealer, std::byte { 2 });
            const auto info = Opener::Inspect(AllOf(before), PayloadSize);
            ASSERT_TRUE(info);
            EXPECT_EQ(info->firstNumber, (change * FrameKey::Frames) - 3);

            const auto afterKeys = AcceptMessage(received, after);
            EXPECT_TRUE(OpensTo(after, afterKeys, std::byte { 2 })) << change;
            EXPECT_TRUE(OpensTo(before, AcceptMessage(received, before), std::byte { 1 })) << "one that was overtaken";
        }
    }
}

// Both sides would agree on a wrong chain too, such as one whose secret stays the same.
TEST(SessionKeysTest, EachKeyComesFromASecretThatReplacedTheLastOne)
{
    const auto derive = [](const Secret& secret, std::string_view label) { return DeriveSecret(secret, {}, std::as_bytes(std::span(label))); };
    auto secret = DeriveSecret(SessionSecret, {}, std::array { static_cast<std::byte>(Direction::ServerToClient), static_cast<std::byte>(CipherType::Aes256Gcm) });
    const auto sent = MakeSent(0);
    Sealer sealer(sent);
    for (std::uint64_t index = 0; index < 3; ++index) {
        const auto sealed = SealMessage(sealer, std::byte { 9 });
        auto key = derive(secret, "SNP key");
        const FrameKeys keys(std::make_shared<FrameKey>(index, key, CipherType::Aes256Gcm, FrameKey::Use::Open), nullptr);
        EXPECT_EQ(key, Secret {}) << "it is wiped";
        EXPECT_TRUE(OpensTo(sealed, keys, std::byte { 9 })) << index;
        secret = derive(secret, "SNP next");
        (void)sent->Take(FrameKey::Frames - MessagePackets);
    }
}

TEST(SessionKeysTest, TheSenderForgetsAKeyWithTheLastMessageThatNeedsIt)
{
    const auto sent = MakeSent(0);
    std::weak_ptr<FrameKey> old;
    {
        const auto message = sent->Take(1);
        old = message.keys.Find(0);
        (void)sent->Take(FrameKey::Frames);
        (void)sent->Take(FrameKey::Frames);
        EXPECT_FALSE(old.expired()) << "a slow thread still seals with it";
    }
    EXPECT_TRUE(old.expired());
    // The current one stays.
    EXPECT_FALSE(std::weak_ptr(sent->Take(1).keys.Find(2 * FrameKey::Frames)).expired());
}

TEST(SessionKeysTest, TheReceiverForgetsAKeyWithTheLastFrameThatMayNeedIt)
{
    constexpr std::uint64_t Boundary = FrameKey::Frames;
    auto received = MakeReceived(0);
    std::weak_ptr<FrameKey> old;
    {
        const auto keys = received.Accept(Boundary - 1, 1);
        ASSERT_TRUE(keys);
        old = keys->Find(Boundary - 1);
    }
    EXPECT_FALSE(old.expired());
    ASSERT_TRUE(received.Accept(Boundary, ReplayWindow::Size - 1));
    EXPECT_FALSE(old.expired()) << "one frame may still come late";
    ASSERT_TRUE(received.Accept(Boundary + ReplayWindow::Size - 1, 1));
    EXPECT_TRUE(old.expired());
    EXPECT_FALSE(received.Accept(Boundary - 2, 1));
}

TEST(SessionKeysTest, ANumberNobodyCanHaveSentIsRefused)
{
    auto received = MakeReceived(0);
    // Would take for ever if a key were made for each number between.
    EXPECT_FALSE(received.Accept(static_cast<std::uint64_t>(-1) - 1, 1));
    EXPECT_FALSE(received.Accept(2 * FrameKey::Frames, 1));
    EXPECT_FALSE(received.Accept(static_cast<std::uint64_t>(-1), 2)) << "past the last number there is";
    EXPECT_TRUE(received.Accept(0, 1)) << "they are not remembered";
    EXPECT_FALSE(received.Accept(0, 1)) << "it came before";
}

TEST(SessionKeysTest, ThreadsNeverShareANumberWhileTheKeyChanges)
{
    constexpr std::size_t Threads = 4;
    constexpr std::size_t Messages = 20;
    constexpr std::uint64_t First = FrameKey::Frames - (Threads * Messages * MessagePackets / 2);
    const auto sent = MakeSent(First);
    std::array<std::vector<IPacket::List>, Threads> sealed;
    {
        std::vector<std::jthread> threads;
        threads.reserve(Threads);
        for (auto& mine : sealed) {
            threads.emplace_back([&mine, &sent] {
                Sealer sealer(sent);
                for (std::size_t i = 0; i < Messages; ++i) {
                    mine.push_back(SealMessage(sealer, std::byte { 5 }));
                }
            });
        }
    }
    auto received = MakeReceived(First);
    for (const auto& mine : sealed) {
        for (const auto& message : mine) {
            EXPECT_TRUE(OpensTo(message, AcceptMessage(received, message), std::byte { 5 }));
            EXPECT_FALSE(AcceptMessage(received, message)) << "sent again by somebody";
        }
    }
}

} // namespace FastTransport::Protocol
