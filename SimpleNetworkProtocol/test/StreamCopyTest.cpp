#include "StreamCopy.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <span>
#include <vector>

namespace FastTransport::Protocol {

TEST(StreamCopyTest, CopiesAnyPlaceAndSizeAndNothingMore)
{
    constexpr std::size_t Room = 400;
    constexpr std::byte Untouched { 0xEE };
    std::vector<std::byte> source(Room);
    for (std::size_t index = 0; index < Room; ++index) {
        source[index] = static_cast<std::byte>(index % 199);
    }
    for (std::size_t from = 0; from < 3; ++from) {
        for (std::size_t place = 0; place < 64; ++place) {
            for (const std::size_t size : { 0U, 1U, 15U, 63U, 64U, 65U, 127U, 128U, 200U, 300U }) {
                std::vector<std::byte> target(Room, Untouched);
                StreamCopy(std::span<const std::byte>(source).subspan(from, size), std::span(target).subspan(place, size));
                const auto copied = std::span(target).subspan(place, size);
                ASSERT_TRUE(std::ranges::equal(copied, std::span(source).subspan(from, size))) << from << " " << place << " " << size;
                ASSERT_EQ(std::ranges::count(std::span(target).first(place), Untouched), place);
                ASSERT_EQ(std::ranges::count(std::span(target).subspan(place + size), Untouched), Room - place - size);
            }
        }
    }
}

} // namespace FastTransport::Protocol
