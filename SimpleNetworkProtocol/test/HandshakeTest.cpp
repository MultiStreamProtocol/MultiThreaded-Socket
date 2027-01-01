#include "Handshake.hpp"
#include "Hkdf.hpp"
#include "KeyRing.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <filesystem>
#include <format>
#include <fstream>
#include <memory>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace FastTransport::Protocol {

namespace {

    // As in the file, and a line with them.
    constexpr std::string_view OldKey = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    constexpr std::string_view NewKey = "5555555555555555555555555555555555555555555555555555555555555555";
    std::string Line(int keyId, std::string_view key) { return std::format("{} {}\n", keyId, key); }
    constexpr HandshakeContext Context { .connecting = 7, .accepting = 9, .instance = 1234 };

    KeyRing Parse(const std::string& text)
    {
        std::istringstream stream(text);
        return KeyRing::Parse(stream);
    }

    std::shared_ptr<const KeyRing> Share(const std::string& text) { return std::make_shared<const KeyRing>(Parse(text)); }

    std::string GetError(const std::string& text)
    {
        try {
            (void)Parse(text);
        } catch (const std::runtime_error& error) {
            return error.what();
        }
        return {};
    }

} // namespace

TEST(HandshakeTest, BothSidesGetTheSameNewSecret)
{
    const auto keys = Share(Line(1, OldKey));
    const Handshake first(keys);
    const Handshake second(keys);
    const auto answered = Handshake::Answer(*keys, first.MakeHello(Context), Context);
    ASSERT_TRUE(answered);
    EXPECT_EQ(first.Finish(answered->answer, Context), answered->secret);

    const auto other = Handshake::Answer(*keys, second.MakeHello(Context), Context);
    ASSERT_TRUE(other);
    EXPECT_NE(other->secret, answered->secret) << "another session";
    EXPECT_FALSE(second.Finish(answered->answer, Context)) << "an answer to another hello";

    // The same hello is sent again: the one who recorded it learns nothing from that.
    const auto again = Handshake::Answer(*keys, first.MakeHello(Context), Context);
    ASSERT_TRUE(again);
    EXPECT_NE(again->secret, answered->secret);
}

// SYN and SYN-ACK are filled up to the size of a packet.
TEST(HandshakeTest, WhatFollowsTheMessageMeansNothing)
{
    const auto keys = Share(Line(1, OldKey));
    const Handshake handshake(keys);
    const auto hello = handshake.MakeHello(Context);
    std::vector<std::byte> packet(1300, std::byte { 9 });
    std::ranges::copy(hello, packet.begin());
    const auto answered = Handshake::Answer(*keys, packet, Context);
    ASSERT_TRUE(answered);
    EXPECT_EQ(handshake.Finish(answered->answer, Context), answered->secret);
}

TEST(HandshakeTest, AStrangerIsRefused)
{
    const auto keys = Share(Line(1, OldKey));
    const auto strangers = Share(Line(1, NewKey));
    const Handshake stranger(strangers);
    EXPECT_FALSE(Handshake::IsGenuine(*keys, stranger.MakeHello(Context), Context));
    EXPECT_FALSE(Handshake::Answer(*keys, stranger.MakeHello(Context), Context));

    const Handshake handshake(keys);
    const auto answered = Handshake::Answer(*strangers, stranger.MakeHello(Context), Context);
    ASSERT_TRUE(answered);
    EXPECT_FALSE(handshake.Finish(answered->answer, Context));
}

TEST(HandshakeTest, AnyChangeIsNoticed)
{
    const auto keys = Share(Line(1, OldKey));
    const Handshake handshake(keys);
    const auto hello = handshake.MakeHello(Context);
    const auto answered = Handshake::Answer(*keys, hello, Context);
    ASSERT_TRUE(answered);
    for (std::size_t i = 0; i < Handshake::MessageSize; ++i) {
        auto changed = hello;
        changed.at(i) ^= std::byte { 1 };
        EXPECT_FALSE(Handshake::Answer(*keys, changed, Context)) << i;
        changed = answered->answer;
        changed.at(i) ^= std::byte { 1 };
        EXPECT_FALSE(handshake.Finish(changed, Context)) << i;
    }
    EXPECT_FALSE(Handshake::Answer(*keys, std::span(hello).first(Handshake::MessageSize - 1), Context));
    EXPECT_FALSE(Handshake::Answer(*keys, {}, Context));
    EXPECT_FALSE(handshake.Finish(hello, Context)) << "sent back to the one who made it";

    for (const HandshakeContext& other : { HandshakeContext { .connecting = 8, .accepting = 9, .instance = 1234 }, HandshakeContext { .connecting = 7, .accepting = 9, .instance = 1235 } }) {
        EXPECT_FALSE(Handshake::Answer(*keys, hello, other));
        EXPECT_FALSE(handshake.Finish(answered->answer, other));
    }
    EXPECT_FALSE(handshake.Finish(answered->answer, { .connecting = 7, .accepting = 10, .instance = 1234 }));
}

// First the accepting side gets the new key, then the other one uses it.
TEST(HandshakeTest, AKeyCanBeReplaced)
{
    const auto both = Share(Line(1, OldKey).append(Line(2, NewKey)));
    for (const auto& connecting : { Share(Line(1, OldKey)), Share(Line(2, NewKey)), Share(Line(2, NewKey).append(Line(1, OldKey))) }) {
        const Handshake handshake(connecting);
        const auto answered = Handshake::Answer(*both, handshake.MakeHello(Context), Context);
        ASSERT_TRUE(answered);
        EXPECT_EQ(handshake.Finish(answered->answer, Context), answered->secret);
    }
    const Handshake late(Share(Line(1, OldKey)));
    EXPECT_FALSE(Handshake::Answer(*Share(Line(2, NewKey)), late.MakeHello(Context), Context));
}

TEST(KeyRingTest, ReadsKeysAndComments)
{
    const auto ring = Parse(std::format("# of the office\n\n 12 {} # since May\n3 {}\n", NewKey, OldKey));
    EXPECT_EQ(ring.GetFirstId(), 12U);
    ASSERT_NE(ring.Find(3), nullptr);
    EXPECT_EQ(ring.Find(3)->front(), std::byte { 0xaa });
    EXPECT_EQ(ring.Find(4), nullptr);
}

TEST(KeyRingTest, AWrongFileIsRefusedWithoutShowingAKey)
{
    for (const std::string& text : {
             std::string(),
             std::string("# nothing"),
             std::string(OldKey),
             std::format("1 {}a", OldKey),
             std::format("1 {}", OldKey.substr(1)),
             std::format("x {}", OldKey),
             std::format("-1 {}", OldKey),
             std::format("1 {} more", OldKey),
             std::format("1 g{}", OldKey.substr(1)),
             Line(1, OldKey).append(Line(1, NewKey)),
         }) {
        const auto error = GetError(text);
        EXPECT_NE(error, "") << text;
        EXPECT_EQ(error.find(OldKey.substr(0, 8)), std::string::npos) << error;
    }
}

TEST(KeyRingTest, OthersMayNotReadTheFile)
{
    using std::filesystem::perms;
    const auto path = std::filesystem::temp_directory_path() / "KeyRingTest.keys";
    std::ofstream(path) << Line(1, OldKey);
    std::filesystem::permissions(path, perms::owner_read | perms::owner_write);
    EXPECT_EQ(KeyRing::Load(path).GetFirstId(), 1U);
    std::filesystem::permissions(path, perms::group_read, std::filesystem::perm_options::add);
    EXPECT_THROW((void)KeyRing::Load(path), std::runtime_error);
    std::filesystem::remove(path);
    EXPECT_THROW((void)KeyRing::Load(path), std::runtime_error);
}

} // namespace FastTransport::Protocol
