#ifdef __linux__

#include <gtest/gtest.h>
#include <string>

#include "BlockCache.hpp"
#include "FakeSession.hpp"
#include "FileSystem.hpp"

namespace {

class InitOnly : public FastTransport::FileSystem::FileSystem {
public:
    using FileSystem::directWritesSafe;
    using FileSystem::FuseInit;
};

} // namespace

// Regression: with the kernel's default of 12 the 13th random read waited for the others.
TEST(FuseInitTest, ManyReadsMayWaitForTheServerAtOnce)
{
    const bool before = InitOnly::directWritesSafe;
    // With a session: libfuse finds it from the fuse_conn_info.
    const FastTransport::Test::FakeSession session(InitOnly::FuseInit, "max_read=" + std::to_string(FastTransport::FileSystem::BlockCache::MaxKernelRead));
    InitOnly::directWritesSafe = before; // of the tests with a mount
    const auto init = session.LastInit();
    EXPECT_EQ(init.max_background, 256U);
    EXPECT_GT(init.congestion_threshold, 12U) << "libfuse derives it";
}

#endif // __linux__
