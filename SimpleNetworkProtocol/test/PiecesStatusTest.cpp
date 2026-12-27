#include "PiecesStatus.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <random>
#include <vector>

#include "PieceStatus.hpp"

namespace {

using FastTransport::FileSystem::PiecesStatus;
using FastTransport::FileSystem::PieceStatus;

constexpr std::array Statuses { PieceStatus::NotFound, PieceStatus::InFlight, PieceStatus::InCache, PieceStatus::OnDisk, PieceStatus::Zero };

std::size_t CountRuns(const std::vector<PieceStatus>& blocks)
{
    std::size_t runs = 0;
    auto previous = PieceStatus::NotFound;
    for (const auto status : blocks) {
        if (status != PieceStatus::NotFound && status != previous) {
            ++runs;
        }
        previous = status;
    }
    return runs;
}

std::vector<std::size_t> FindInFlight(const std::vector<PieceStatus>& blocks, std::size_t first, std::size_t last)
{
    std::vector<std::size_t> found;
    for (std::size_t index = first; index <= last && index < blocks.size(); ++index) {
        if (blocks.at(index) == PieceStatus::InFlight) {
            found.push_back(index);
        }
    }
    return found;
}

} // namespace

TEST(PiecesStatusTest, AgreesWithAVector)
{
    constexpr std::size_t Blocks = 60;
    std::mt19937 random(5); // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed)
    const auto upTo = [&](std::size_t limit) { return static_cast<std::size_t>(random()) % limit; };
    for (int round = 0; round < 200; ++round) {
        PiecesStatus pieces(Blocks / 2);
        std::vector<PieceStatus> expected(Blocks / 2, PieceStatus::NotFound);
        for (int step = 0; step < 40; ++step) {
            const auto status = Statuses.at(upTo(Statuses.size()));
            const std::size_t first = upTo(expected.size());
            if (const auto kind = upTo(8); kind == 0) {
                const std::size_t size = 1 + upTo(Blocks);
                pieces.Grow(size);
                expected.resize(std::max(expected.size(), size), PieceStatus::NotFound);
            } else if (kind < 4) {
                pieces.SetStatus(first, status);
                expected.at(first) = status;
            } else {
                const std::size_t last = std::min(expected.size() - 1, first + upTo(20));
                pieces.SetRange(first, last, status);
                for (std::size_t index = first; index <= last; ++index) {
                    expected.at(index) = status;
                }
            }

            ASSERT_EQ(pieces.Size(), expected.size());
            for (std::size_t index = 0; index < expected.size(); ++index) {
                ASSERT_EQ(pieces.GetStatus(index), expected.at(index)) << index;
            }
            ASSERT_EQ(pieces.CountRuns(), CountRuns(expected)) << "runs that touch are merged";
            const std::size_t from = upTo(expected.size());
            const std::size_t until = from + upTo(20);
            ASSERT_EQ(pieces.GetInFlight(from, until), FindInFlight(expected, from, until)) << from << " to " << until;
        }
    }
}

TEST(PiecesStatusTest, HugeRangeIsOneRun)
{
    constexpr std::size_t Blocks = std::size_t { 1 } << 46U;
    PiecesStatus pieces(Blocks);
    pieces.SetRange(0, Blocks - 1, PieceStatus::Zero);
    EXPECT_EQ(pieces.CountRuns(), 1U);
    EXPECT_EQ(pieces.GetStatus(Blocks - 1), PieceStatus::Zero);

    pieces.SetStatus(Blocks / 2, PieceStatus::InFlight);
    EXPECT_EQ(pieces.CountRuns(), 3U);
    EXPECT_EQ(pieces.GetInFlight(0, Blocks - 1), std::vector<std::size_t> { Blocks / 2 });

    pieces.SetStatus(Blocks / 2, PieceStatus::Zero);
    EXPECT_EQ(pieces.CountRuns(), 1U);
}
