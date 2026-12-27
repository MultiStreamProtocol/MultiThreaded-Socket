#include "IncomingSyns.hpp"
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <optional>
#include <stop_token>

#include "ConnectionAddr.hpp"
#include "HeaderTypes.hpp"

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

namespace {
    constexpr IncomingSyns::clock::time_point Begin { 100s };

    IncomingSyn MakeSyn(ConnectionID peer, std::uint32_t instance, std::uint16_t port)
    {
        return { .address = ConnectionAddr("127.0.0.1", port), .peer = peer, .instance = instance };
    }

    IncomingSyn MakeSyn(ConnectionID peer)
    {
        return MakeSyn(peer, 1, 1000);
    }

    // The connection ID of the SYN taken, 0 if there was none.
    ConnectionID TakePeer(IncomingSyns& syns, IncomingSyns::clock::time_point now)
    {
        const std::optional<IncomingSyn> syn = syns.Take(now);
        return syn.has_value() ? syn->peer : ConnectionID { 0 };
    }
} // namespace

TEST(IncomingSynsTest, KeepsTheLatest)
{
    constexpr ConnectionID Count = 10000;
    IncomingSyns syns;
    for (ConnectionID peer = 1; peer <= Count; ++peer) {
        syns.Add(MakeSyn(peer), Begin);
        ASSERT_LE(syns.GetCount(), IncomingSyns::MaxCount);
    }
    EXPECT_EQ(syns.GetCount(), IncomingSyns::MaxCount);
    EXPECT_EQ(TakePeer(syns, Begin), Count);
    EXPECT_EQ(TakePeer(syns, Begin), Count - 1);
    EXPECT_EQ(syns.GetCount(), IncomingSyns::MaxCount - 2);
}

TEST(IncomingSynsTest, RepeatedSynIsTheLatestAgain)
{
    IncomingSyns syns;
    syns.Add(MakeSyn(1), Begin);
    syns.Add(MakeSyn(2), Begin);
    syns.Add(MakeSyn(1), Begin + 1s);
    EXPECT_EQ(syns.GetCount(), 2U);
    EXPECT_EQ(TakePeer(syns, Begin + 1s), 1);
    EXPECT_EQ(TakePeer(syns, Begin + 1s), 2);
    EXPECT_EQ(TakePeer(syns, Begin + 1s), 0);
}

TEST(IncomingSynsTest, SilentOnesExpire)
{
    IncomingSyns syns;
    syns.Add(MakeSyn(1), Begin);
    EXPECT_EQ(TakePeer(syns, Begin + IncomingSyns::Lifetime - 1ms), 1);

    syns.Add(MakeSyn(1), Begin);
    EXPECT_EQ(TakePeer(syns, Begin + IncomingSyns::Lifetime), 0);
    EXPECT_EQ(syns.GetCount(), 0U);

    syns.Add(MakeSyn(1), Begin);
    syns.Add(MakeSyn(1), Begin + 1s);
    EXPECT_EQ(TakePeer(syns, Begin + IncomingSyns::Lifetime), 1) << "it was repeated";
}

TEST(IncomingSynsTest, ProgramStartedAnewReplacesItsOldSyns)
{
    IncomingSyns syns;
    syns.Add(MakeSyn(1, 1, 1000), Begin);
    syns.Add(MakeSyn(2, 1, 1000), Begin);
    EXPECT_EQ(syns.GetCount(), 2U) << "two connections of one program";
    syns.Add(MakeSyn(3, 1, 2000), Begin);
    syns.Add(MakeSyn(4, 2, 1000), Begin);
    EXPECT_EQ(syns.GetCount(), 2U) << "the other address stays";
    EXPECT_EQ(TakePeer(syns, Begin), 4);
    EXPECT_EQ(TakePeer(syns, Begin), 3);
}

TEST(IncomingSynsTest, StoppedWaitTellsWhatIsThere)
{
    const std::stop_source stop;
    stop.request_stop();
    IncomingSyns syns;
    EXPECT_FALSE(syns.Wait(stop.get_token()));
    // Wait looks at the clock itself.
    syns.Add(MakeSyn(1), IncomingSyns::clock::now());
    EXPECT_TRUE(syns.Wait(stop.get_token()));
}

} // namespace FastTransport::Protocol
