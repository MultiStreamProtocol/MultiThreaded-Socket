#include "UnsyncedChanges.hpp"
#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <utility>

namespace {

using FastTransport::FileSystem::UnsyncedChanges;
constexpr std::uint64_t MiB = 1ULL << 20U;

// Whether the application waits for it.
bool WriteWaits(UnsyncedChanges& unsynced, std::uint64_t length)
{
    UnsyncedChanges::Reply reply = [](int /*error*/) { };
    (void)unsynced.AddWrite(nullptr, 0, static_cast<std::size_t>(length), reply);
    return !reply;
}

} // namespace

// 256 MB were the limit on any link: with a long round trip and loss the writer waited.
TEST(UnsyncedChangesTest, ALongLinkTakesMore)
{
    UnsyncedChanges unsynced;
    unsynced.SetLimit(1024 * MiB);
    // 1 Gbit/s and 20 ms.
    unsynced.SetLinkBytes(3 * MiB);
    EXPECT_FALSE(WriteWaits(unsynced, UnsyncedChanges::MaxNear)) << "on any link";
    EXPECT_TRUE(WriteWaits(unsynced, 1));
    EXPECT_FALSE(unsynced.TakeConfirmed());

    // 10 Gbit/s and 100 ms.
    unsynced.SetLinkBytes(120 * MiB);
    EXPECT_TRUE(unsynced.TakeConfirmed()) << "that one need not wait any more";
    EXPECT_FALSE(WriteWaits(unsynced, 200 * MiB));
    EXPECT_TRUE(WriteWaits(unsynced, 100 * MiB));
}

TEST(UnsyncedChangesTest, TheSettingIsTheMost)
{
    for (const std::uint64_t setting : { std::uint64_t { 0 }, 32 * MiB, 300 * MiB }) {
        UnsyncedChanges unsynced;
        unsynced.SetLimit(setting);
        unsynced.SetLinkBytes(1024 * MiB);
        EXPECT_EQ(unsynced.GetLimit(), setting);
    }
}
