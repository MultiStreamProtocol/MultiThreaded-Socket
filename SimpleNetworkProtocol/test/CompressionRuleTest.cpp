#include "CompressionRule.hpp"
#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

namespace {
    constexpr double Megabyte = 1e6;

    // One core compresses 500 MB/s to a third.
    class Link {
    public:
        // Sends for a second over a link of this speed. The share of messages compressed.
        double Send(double bytesPerSecond)
        {
            constexpr int Messages = 1000;
            constexpr std::size_t Size = std::size_t { 128 } * 1024;
            int compressed = 0;
            for (int message = 0; message < Messages; ++message) {
                _now += 1ms;
                _delivered += static_cast<std::uint64_t>(bytesPerSecond / Messages);
                const bool isWorthIt = _rule.IsWorthIt(_now, _delivered);
                compressed += isWorthIt ? 1 : 0;
                _rule.Note(Size, isWorthIt ? Size / 3 : Size, isWorthIt ? std::optional<CompressionRule::Clock::duration>(262us) : std::nullopt);
            }
            return static_cast<double>(compressed) / Messages;
        }

    private:
        CompressionRule _rule { 2 };
        CompressionRule::Clock::time_point _now { 1s };
        std::uint64_t _delivered = 0;
    };
} // namespace

TEST(CompressionRuleTest, ASlowLinkGetsAllCompressed)
{
    EXPECT_EQ(Link().Send(110 * Megabyte), 1.0);
}

TEST(CompressionRuleTest, AFastLinkGetsAlmostNothingCompressed)
{
    EXPECT_LT(Link().Send(1500 * Megabyte), 0.05);
}

TEST(CompressionRuleTest, ItFollowsTheLink)
{
    Link link;
    (void)link.Send(1500 * Megabyte);
    EXPECT_GT(link.Send(110 * Megabyte), 0.9);
    EXPECT_LT(link.Send(1500 * Megabyte), 0.1);
}

TEST(CompressionRuleTest, ParseCompression)
{
    EXPECT_EQ(ParseCompression("never"), Compression::Never);
    EXPECT_EQ(ParseCompression("auto"), Compression::Auto);
    EXPECT_EQ(ParseCompression("always"), Compression::Always);
    EXPECT_EQ(ParseCompression(""), std::nullopt);
    EXPECT_EQ(ParseCompression("Auto"), std::nullopt);
}

} // namespace FastTransport::Protocol
