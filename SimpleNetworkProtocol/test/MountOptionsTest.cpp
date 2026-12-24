#include "FileSystem.hpp"
#include <gtest/gtest.h>

namespace {

using FastTransport::FileSystem::FileSystem;

// Regression: the kernel turned away everybody but the user who mounted.
TEST(MountOptionsTest, RootLetsOtherUsersIn)
{
    EXPECT_EQ(FileSystem::GetMountOptions("", true), "allow_other,default_permissions");
    EXPECT_EQ(FileSystem::GetMountOptions("fsname=snp", true), "fsname=snp,allow_other,default_permissions");
}

// fusermount3 refuses allow_other without user_allow_other in /etc/fuse.conf.
TEST(MountOptionsTest, AnotherUserHasToAsk)
{
    EXPECT_EQ(FileSystem::GetMountOptions("", false), "");
    EXPECT_EQ(FileSystem::GetMountOptions("fsname=allow_other", false), "fsname=allow_other");
}

// Nobody but the kernel checks what others may do.
TEST(MountOptionsTest, OthersNeverComeInUnchecked)
{
    EXPECT_EQ(FileSystem::GetMountOptions("allow_other", false), "allow_other,default_permissions");
    EXPECT_EQ(FileSystem::GetMountOptions("allow_root", true), "allow_root,default_permissions");
    EXPECT_EQ(FileSystem::GetMountOptions("default_permissions,allow_other", true), "default_permissions,allow_other");
}

} // namespace
