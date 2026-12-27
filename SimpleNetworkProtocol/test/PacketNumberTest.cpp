#include "PacketNumber.hpp"
#include <gtest/gtest.h>

namespace FastTransport::Protocol {

namespace {
    constexpr PacketNumber Overflow = PacketNumber { 1 } << 32U;
} // namespace

TEST(PacketNumberTest, NumbersGoOnAfterTheOverflow)
{
    for (const PacketNumber overflow : { Overflow, 5 * Overflow }) {
        EXPECT_EQ(FromWire(0xFFFFFFFFU, overflow - 2), overflow - 1);
        EXPECT_EQ(FromWire(0, overflow - 1), overflow);
        EXPECT_EQ(FromWire(7, overflow - 1), overflow + 7);
        EXPECT_EQ(FromWire(8, overflow + 7), overflow + 8);
        EXPECT_EQ(FromWire(ToWire(overflow + 3), overflow + 3), overflow + 3);
    }
}

TEST(PacketNumberTest, LateNumbersGoBack)
{
    EXPECT_EQ(FromWire(90, 100), 90U);
    EXPECT_EQ(FromWire(0xFFFFFFFFU, Overflow + 5), Overflow - 1);
    EXPECT_EQ(FromWire(0xFFFFFFF0U, (3 * Overflow) + 5), (3 * Overflow) - 16);
}

// There is nothing to go back to: such a number is far ahead, and refused.
TEST(PacketNumberTest, NothingIsBeforeZero)
{
    EXPECT_EQ(FromWire(0, 1), 0U);
    EXPECT_EQ(FromWire(0xFFFFFFFFU, 1), Overflow - 1);
    EXPECT_EQ(FromWire(4000000000U, 0), 4000000000U);
}

TEST(PacketNumberTest, IsLaterWorksAcrossTheOverflow)
{
    EXPECT_TRUE(IsLater(2, 1));
    EXPECT_FALSE(IsLater(1, 2));
    EXPECT_FALSE(IsLater(1, 1));
    EXPECT_TRUE(IsLater(0, 0xFFFFFFFFU));
    EXPECT_FALSE(IsLater(0xFFFFFFFFU, 0));
}

} // namespace FastTransport::Protocol
