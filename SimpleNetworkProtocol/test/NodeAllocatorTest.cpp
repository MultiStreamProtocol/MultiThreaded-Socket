#include "NodeAllocator.hpp"
#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>

#include "MultiList.hpp"

using FastTransport::Containers::KeepSpareNodes;
using FastTransport::Containers::MultiList;
using FastTransport::Containers::NodeAllocator;

namespace {

struct Large {
    std::array<std::byte, 128> bytes;
} __attribute__((aligned(128)));

} // namespace

TEST(NodeAllocatorTest, FreedNodeIsUsedAgain)
{
    if (!KeepSpareNodes) {
        GTEST_SKIP() << "not with ASan";
    }
    NodeAllocator<Large> allocator;
    Large* const first = allocator.allocate(1);
    const auto address = std::bit_cast<std::uintptr_t>(first);
    allocator.deallocate(first, 1);
    Large* const second = allocator.allocate(1);
    EXPECT_EQ(std::bit_cast<std::uintptr_t>(second), address);
    Large* const third = allocator.allocate(1);
    EXPECT_NE(std::bit_cast<std::uintptr_t>(third), address);
    allocator.deallocate(second, 1);
    allocator.deallocate(third, 1);
}

// More than a thread keeps, made by one thread and freed by another that ends.
TEST(NodeAllocatorTest, NodesGoToAnotherThread)
{
    static constexpr int Count = 600000;
    MultiList<int> list;
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < Count; ++i) {
            list.push_back(auto(i));
        }
        std::thread([taken = std::move(list)] mutable {
            int expected = 0;
            for (const int value : taken) {
                ASSERT_EQ(value, expected++);
            }
            EXPECT_EQ(expected, Count);
            const MultiList<int> gone = std::move(taken);
        }).join();
        list = {};
    }
}
