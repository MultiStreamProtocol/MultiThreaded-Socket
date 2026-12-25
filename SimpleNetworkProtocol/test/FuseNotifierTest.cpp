#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <iostream>
#include <spawn.h>
#include <string>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include "FuseNotifier.hpp"

// What NotifyInvalAllJob asks of the kernel, checked on a real mount: names
// and attributes with a long timeout are asked again after the notification.

namespace {

using namespace std::chrono_literals;

constexpr const char* MountPoint = "/tmp/mnt_fuse_notifier";
constexpr fuse_ino_t FileInode = 2;
constexpr double LongTimeout = 1000.0;

struct Counters {
    std::atomic<int> lookups { 0 };
    std::atomic<int> getattrs { 0 };
} __attribute__((aligned(8)));

struct stat Attributes(fuse_ino_t inode)
{
    struct stat attr {};
    attr.st_ino = inode;
    attr.st_mode = inode == FUSE_ROOT_ID ? S_IFDIR | 0755 : S_IFREG | 0444; // NOLINT(bugprone-signed-bitwise)
    attr.st_nlink = 1;
    return attr;
}

void Lookup(fuse_req_t request, fuse_ino_t /*parent*/, const char* name)
{
    static_cast<Counters*>(fuse_req_userdata(request))->lookups++;
    fuse_entry_param entry {}; // inode 0: a negative entry
    entry.entry_timeout = LongTimeout;
    if (std::strcmp(name, "file") == 0) {
        entry.ino = FileInode;
        entry.attr_timeout = LongTimeout;
        entry.attr = Attributes(FileInode);
    }
    fuse_reply_entry(request, &entry);
}

void GetAttr(fuse_req_t request, fuse_ino_t inode, fuse_file_info* /*fileInfo*/)
{
    if (inode == FileInode) {
        static_cast<Counters*>(fuse_req_userdata(request))->getattrs++;
    }
    const struct stat attr = Attributes(inode);
    fuse_reply_attr(request, &attr, LongTimeout);
}

void Unmount()
{
    std::string prog = "fusermount3";
    std::string flag = "-u";
    std::string path = MountPoint;
    std::array<char*, 4> args = { prog.data(), flag.data(), path.data(), nullptr };
    pid_t pid = 0;
    if (posix_spawnp(&pid, args[0], nullptr, nullptr, args.data(), environ) == 0) { // NOLINT(misc-include-cleaner)
        waitpid(pid, nullptr, 0);
    }
}

// Calls stat until `counter` passes `before`, i.e. the kernel asked again.
bool AskedAgain(const std::string& path, const std::atomic<int>& counter, int before)
{
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (counter == before && std::chrono::steady_clock::now() < deadline) {
        struct stat attr {};
        (void)stat(path.c_str(), &attr);
        std::this_thread::sleep_for(10ms);
    }
    return counter > before;
}

} // namespace

TEST(FuseNotifierTest, KernelAsksAgainForNamesAndAttributes)
{
    Unmount(); // leftover from a crashed run
    std::filesystem::create_directories(MountPoint);

    Counters counters;
    fuse_lowlevel_ops operations {};
    operations.lookup = Lookup;
    operations.getattr = GetAttr;
    std::string program = "FuseNotifierTest";
    std::array<char*, 1> argv = { program.data() };
    fuse_args args = FUSE_ARGS_INIT(static_cast<int>(argv.size()), argv.data());
    fuse_session* session = fuse_session_new(&args, &operations, sizeof(operations), &counters);
    fuse_opt_free_args(&args);
    ASSERT_NE(session, nullptr);
    ASSERT_EQ(fuse_session_mount(session, MountPoint), 0);
    std::jthread loop([session] { fuse_session_loop(session); });

    const std::string file = std::string(MountPoint) + "/file";
    const std::string missing = std::string(MountPoint) + "/missing";
    struct stat attr {};
    EXPECT_EQ(stat(file.c_str(), &attr), 0);
    EXPECT_NE(stat(missing.c_str(), &attr), 0);
    const int lookups = counters.lookups;
    EXPECT_EQ(stat(file.c_str(), &attr), 0);
    EXPECT_NE(stat(missing.c_str(), &attr), 0);
    EXPECT_EQ(counters.lookups, lookups) << "names are cached";
    EXPECT_EQ(counters.getattrs, 0) << "attributes are cached";

    {
        FastTransport::FileSystem::FuseNotifier notifier(session);
        notifier.InvalidateAttributes(FileInode);
        EXPECT_TRUE(AskedAgain(file, counters.getattrs, 0));

        if (fuse_lowlevel_notify_increment_epoch(session) == 0) { // Linux 6.16
            EXPECT_TRUE(AskedAgain(missing, counters.lookups, lookups));
            const int before = counters.lookups;
            notifier.InvalidateAllNames();
            EXPECT_TRUE(AskedAgain(missing, counters.lookups, before));
        } else {
            std::cout << "[notifier] this kernel cannot drop all names\n";
        }
    }

    Unmount();
    loop.join();
    fuse_session_unmount(session); // frees the name of the mount point
    fuse_session_destroy(session);
}

#endif // __linux__
