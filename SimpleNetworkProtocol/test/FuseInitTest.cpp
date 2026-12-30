#ifdef __linux__

#include <fuse3/fuse_lowlevel.h>
#include <gtest/gtest.h>
#include <linux/fuse.h>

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
    fuse_conn_info connection {};
    connection.proto_major = FUSE_KERNEL_VERSION;
    connection.proto_minor = FUSE_KERNEL_MINOR_VERSION;
    const bool before = InitOnly::directWritesSafe;
    InitOnly::FuseInit(nullptr, &connection);
    InitOnly::directWritesSafe = before; // of the tests with a mount
    EXPECT_GE(connection.max_background, 256U);
    EXPECT_EQ(connection.congestion_threshold, 0U) << "libfuse derives it";
}

#endif // __linux__
