#include <gtest/gtest.h>

#ifdef __linux__

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>

#include "FileHelpers.hpp"
#include "FileTree.hpp"
#include "MountHelpers.hpp"
#include "TestTime.hpp"

using namespace std::chrono_literals;
using FastTransport::Test::Check;
using FastTransport::Test::CountDirEntries;
using FastTransport::Test::CreateWith;
using FastTransport::Test::LazyUnmountAt;
using FastTransport::Test::PrepareTestDirectories;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RunClientWithNotify;
using FastTransport::Test::RunServerWithInotify;
using FastTransport::Test::SameContent;
using FastTransport::Test::SyncFile;
using FastTransport::Test::WaitFor;
using FastTransport::Test::WaitForExists;
using FastTransport::Test::WaitOnServer;
using FastTransport::Test::WriteAll;

namespace {

// The client answers getattr from the attributes it keeps. They must follow
// the client's own changes (the kernel asks again after each of them) and,
// through the server's notifications, changes made on the server.

constexpr uint16_t ServerPort14 = 33700;
constexpr uint16_t ClientPort14 = 33800;
constexpr const char* MountPoint14 = "/tmp/mnt_cached_attrs";
constexpr const char* CacheDir14 = "/tmp/cached_attrs_cache";
constexpr const char* ServerRoot14 = "/tmp/cached_attrs_server";

bool StatOf(const std::filesystem::path& path, struct stat& result)
{
    return stat(path.c_str(), &result) == 0;
}

bool Later(const timespec& after, const timespec& before)
{
    return after.tv_sec > before.tv_sec || (after.tv_sec == before.tv_sec && after.tv_nsec > before.tv_nsec);
}

bool CachedAttrsBody(const char* mountPoint) // NOLINT(readability-function-cognitive-complexity)
{
    const std::filesystem::path mount = mountPoint;
    const std::filesystem::path server = ServerRoot14;
    constexpr mode_t DirMode = 0755;
    constexpr mode_t NewMode = 0600;
    constexpr mode_t PermissionBits = 07777;
    constexpr auto TimeStep = 20ms;

    struct stat before {};
    struct stat after {};
    struct stat onServer {}; // btrfs does not count subdirectories in st_nlink
    bool result = Check(mkdir((mount / "d").c_str(), DirMode) == 0, "mkdir d");
    result = result && Check(StatOf(mount / "d", before), "stat d");

    std::this_thread::sleep_for(TimeStep);
    result = result && Check(CreateWith(mount / "d" / "f", "data"), "create d/f");
    result = result && Check(StatOf(mount / "d", after) && Later(after.st_mtim, before.st_mtim), "create changes the directory mtime");

    before = after;
    result = result && Check(mkdir((mount / "d" / "sub").c_str(), DirMode) == 0, "mkdir d/sub");
    result = result && Check(SyncFile(mount / "d"), "fsync d");
    result = result && Check(StatOf(mount / "d", after) && StatOf(server / "d", onServer) && after.st_nlink == onServer.st_nlink, "mkdir changes the directory links as on the server");

    before = after;
    std::this_thread::sleep_for(TimeStep);
    result = result && Check(rename((mount / "d" / "f").c_str(), (mount / "g").c_str()) == 0, "rename d/f -> g");
    result = result && Check(StatOf(mount / "d", after) && Later(after.st_mtim, before.st_mtim), "rename changes the directory mtime");

    const int file = open((mount / "g").c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    result = result && Check(file >= 0, "open g");
    result = result && Check(fstat(file, &before) == 0 && before.st_nlink == 1, "g has one link");
    result = result && Check(unlink((mount / "g").c_str()) == 0, "unlink g");
    result = result && Check(fstat(file, &after) == 0 && after.st_nlink == 0, "an unlinked open file has no links");
    if (file >= 0) {
        close(file);
    }

    // A temporary file: used after its name is gone, and after another file has
    // taken the name.
    const int temporary = open((mount / "t").c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0644); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    result = result && Check(temporary >= 0, "create t");
    result = result && Check(unlink((mount / "t").c_str()) == 0, "unlink t");
    result = result && Check(CreateWith(mount / "t", "another file"), "create another t");
    result = result && Check(WriteAll(temporary, "hello", 0), "write to the unlinked t");
    result = result && Check(fstat(temporary, &after) == 0 && after.st_nlink == 0 && after.st_size == 5, "fstat of the unlinked t");
    result = result && Check(ftruncate(temporary, 2) == 0 && fchmod(temporary, NewMode) == 0, "ftruncate and fchmod of the unlinked t");
    result = result && Check(fstat(temporary, &after) == 0 && after.st_size == 2 && (after.st_mode & PermissionBits) == NewMode, "the unlinked t is changed"); // NOLINT(bugprone-signed-bitwise)
    if (temporary >= 0) {
        close(temporary);
    }
    result = result && Check(SyncFile(mount), "fsync the root");
    result = result && SameContent(ReadWhole(server / "t"), "another file", "the other t is not touched");

    result = result && Check(CreateWith(mount / "h", "data"), "create h");
    result = result && Check(StatOf(mount / "h", before), "stat h");
    result = result && Check(SyncFile(mount / "h"), "fsync h");
    std::error_code error;
    std::filesystem::permissions(server / "h", static_cast<std::filesystem::perms>(NewMode), error); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    result = result && Check(!error, "chmod on the server");
    bool changed = false;
    for (int attempt = 0; attempt < 100 && !changed; ++attempt) { // NOLINT(readability-magic-numbers)
        changed = StatOf(mount / "h", after) && (after.st_mode & PermissionBits) == NewMode; // NOLINT(bugprone-signed-bitwise)
        if (!changed) {
            std::this_thread::sleep_for(50ms);
        }
    }
    result = result && Check(changed, "a chmod on the server reaches the client");

    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, CachedAttributesFollowChanges)
{
    std::filesystem::remove_all(ServerRoot14);
    std::filesystem::create_directories(ServerRoot14);
    PrepareTestDirectories(MountPoint14, CacheDir14);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort14, ServerRoot14, CacheDir14);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort14, MountPoint14, CacheDir14, ServerRoot14, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return CachedAttrsBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint14);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "attributes answered from the client cache must follow own and server-side changes";
}

namespace {

// A directory this client made: it answers lookups of missing names and
// unlinks of files itself, and sends the unlinks without waiting. The server
// must still end up with the same entries, and a file created on the server
// behind the client's back must still appear.

constexpr uint16_t ServerPort16 = 34100;
constexpr uint16_t ClientPort16 = 34200;
constexpr const char* MountPoint16 = "/tmp/mnt_known_dir";
constexpr const char* CacheDir16 = "/tmp/known_dir_cache";
constexpr const char* ServerRoot16 = "/tmp/known_dir_server";

bool KnownDirBody(const char* mountPoint) // NOLINT(readability-function-cognitive-complexity)
{
    const std::filesystem::path mount = mountPoint;
    const std::filesystem::path server = ServerRoot16;
    constexpr mode_t DirMode = 0755;

    bool result = Check(mkdir((mount / "d").c_str(), DirMode) == 0, "mkdir d");
    struct stat mountStat {};
    result = result && Check(stat((mount / "d" / "x").c_str(), &mountStat) != 0 && errno == ENOENT, "missing name");
    const std::string longName(300, 'n');
    result = result && Check(stat((mount / "d" / longName).c_str(), &mountStat) != 0 && errno == ENAMETOOLONG, "too long a name");

    for (int round = 0; round < 3; ++round) {
        const std::string data = "round " + std::to_string(round);
        result = result && Check(CreateWith(mount / "d" / "x", data), "create d/x");
        result = result && SameContent(ReadWhole(mount / "d" / "x"), data, "mount reads d/x");
        result = result && Check(WaitOnServer(server / "d" / "x", true), "d/x reaches the server");
        result = result && Check(unlink((mount / "d" / "x").c_str()) == 0, "unlink d/x");
        result = result && Check(stat((mount / "d" / "x").c_str(), &mountStat) != 0 && errno == ENOENT, "unlinked d/x is gone");
        result = result && Check(WaitOnServer(server / "d" / "x", false), "the unlink reaches the server");
    }
    result = result && Check(CreateWith(mount / "d" / "y", "kept"), "create d/y");
    result = result && Check(SyncFile(mount / "d" / "y"), "fsync d/y");
    result = result && SameContent(ReadWhole(server / "d" / "y"), "kept", "server d/y");
    // The kernel looks up an existing name again for O_EXCL: the client
    // answers it, and the file stays usable.
    for (int round = 0; round < 3; ++round) {
        const int exclusive = open((mount / "d" / "y").c_str(), O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0644); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        result = result && Check(exclusive < 0 && errno == EEXIST, "O_EXCL on an existing name");
        if (exclusive >= 0) {
            close(exclusive);
        }
    }
    result = result && SameContent(ReadWhole(mount / "d" / "y"), "kept", "mount reads d/y after the lookups");

    // Created on the server: the notification adds it to the known entries.
    std::ofstream(server / "d" / "z") << "remote";
    result = result && Check(WaitForExists(mount / "d" / "z", true), "a file created on the server appears");
    // The name and the content come with separate notifications.
    result = result && Check(WaitFor([&] { return ReadWhole(mount / "d" / "z") == "remote"; }), "mount reads d/z");

    // Deleted on the server first: the client's unlink still succeeds for the
    // kernel, and the name is gone everywhere.
    std::filesystem::remove(server / "d" / "y");
    result = result && Check(WaitForExists(mount / "d" / "y", false), "a file deleted on the server disappears");

    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, KnownDirectoryAnswersLocally)
{
    std::filesystem::remove_all(ServerRoot16);
    std::filesystem::create_directories(ServerRoot16);
    PrepareTestDirectories(MountPoint16, CacheDir16);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort16, ServerRoot16, CacheDir16);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort16, MountPoint16, CacheDir16, ServerRoot16, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return KnownDirBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint16);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "a directory the client made must answer locally and stay in step with the server";
}

namespace {

constexpr uint16_t ServerPort18 = 34500;
constexpr uint16_t ClientPort18 = 34600;
constexpr const char* MountPoint18 = "/tmp/mnt_unused_data";
constexpr const char* CacheDir18 = "/tmp/unused_data_cache";
constexpr const char* ServerRoot18 = "/tmp/unused_data_server";

bool UnusedDataBody(FastTransport::FileSystem::FileTree& tree, const char* mountPoint)
{
    const auto file = std::filesystem::path(mountPoint) / "file";
    bool result = SameContent(ReadWhole(file), "data", "read");
    result = result && Check(tree.GetCache().GetCachedPackets() > 0, "the data is cached");
    tree.GetCache().SetDataLifetime(1s);
    for (int i = 0; i < 100 && tree.GetCache().GetCachedPackets() > 0; ++i) {
        std::this_thread::sleep_for(100ms);
    }
    result = result && Check(tree.GetCache().GetCachedPackets() == 0, "unused data is dropped");
    result = result && SameContent(ReadWhole(file), "data", "read again");
    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, UnusedDataIsDropped)
{
    std::filesystem::remove_all(ServerRoot18);
    std::filesystem::create_directories(ServerRoot18);
    std::ofstream(std::filesystem::path(ServerRoot18) / "file") << "data";
    PrepareTestDirectories(MountPoint18, CacheDir18);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort18, ServerRoot18, CacheDir18);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort18, MountPoint18, CacheDir18, ServerRoot18, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& tree, const char* mountPoint) -> bool {
                return UnusedDataBody(tree, mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint18);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "data not used for the lifetime must leave the cache";
}

namespace {

constexpr uint16_t ServerPort19 = 34700;
constexpr uint16_t ClientPort19 = 34800;
constexpr const char* MountPoint19 = "/tmp/mnt_unused_metadata";
constexpr const char* CacheDir19 = "/tmp/unused_metadata_cache";
constexpr const char* ServerRoot19 = "/tmp/unused_metadata_server";

bool UnusedMetadataBody(FastTransport::FileSystem::FileTree& tree, const char* mountPoint)
{
    const std::filesystem::path mount(mountPoint);
    const auto file = mount / "a" / "b" / "file";
    bool result = SameContent(ReadWhole(file), "data", "read");
    result = result && Check(CountDirEntries((mount / "a" / "b").string()) == 2, "listed");
    // Like a shell that stands in the directory.
    const int cwd = open((mount / "cwd").c_str(), O_PATH | O_DIRECTORY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg, hicpp-vararg, bugprone-signed-bitwise)
    result = result && Check(cwd >= 0, "open cwd") && Check(tree.GetTrackedLeaves() == 5, "a, b, c, file, cwd are known");

    tree.SetMetadataLifetime(1s);
    tree.GetCache().SetDataLifetime(1s);
    for (int i = 0; i < 100 && tree.GetTrackedLeaves() != 1; ++i) {
        std::this_thread::sleep_for(100ms);
    }
    std::cerr << "[test] entries left: " << tree.GetTrackedLeaves() << '\n';
    result = result && Check(tree.GetTrackedLeaves() == 1, "only the directory in use is left");
    result = result && Check(std::filesystem::read_symlink("/proc/self/fd/" + std::to_string(cwd)) == mount / "cwd", "the directory in use keeps its name");
    close(cwd);
    result = result && SameContent(ReadWhole(file), "data", "read again");
    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, UnusedMetadataIsDropped)
{
    std::filesystem::remove_all(ServerRoot19);
    std::filesystem::create_directories(std::filesystem::path(ServerRoot19) / "a" / "b" / "c");
    std::filesystem::create_directories(std::filesystem::path(ServerRoot19) / "cwd");
    std::ofstream(std::filesystem::path(ServerRoot19) / "a" / "b" / "file") << "data";
    PrepareTestDirectories(MountPoint19, CacheDir19);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort19, ServerRoot19, CacheDir19);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort19, MountPoint19, CacheDir19, ServerRoot19, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& tree, const char* mountPoint) -> bool {
                return UnusedMetadataBody(tree, mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint19);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "metadata not used for the lifetime must leave the cache";
}

#endif // __linux__
