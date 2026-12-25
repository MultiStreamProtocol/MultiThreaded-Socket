#include <gtest/gtest.h>

#ifdef __linux__

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileHelpers.hpp"
#include "FileTree.hpp"
#include "MountHelpers.hpp"
#include "TestTime.hpp"
#include "jprocess.hpp"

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
using FastTransport::Test::WaitForExists;

namespace {

constexpr uint16_t ServerPort4 = 31700;
constexpr uint16_t ClientPort4 = 31800;
constexpr const char* MountPoint4 = "/tmp/mnt_notify_create";
constexpr const char* CacheDir4 = "/tmp/notify_create_cache";
constexpr const char* ServerRoot4 = "/tmp/notify_create_server";
constexpr uint16_t ServerPort5 = 31900;
constexpr uint16_t ClientPort5 = 32000;
constexpr const char* MountPoint5 = "/tmp/mnt_notify_delete";
constexpr const char* CacheDir5 = "/tmp/notify_delete_cache";
constexpr const char* ServerRoot5 = "/tmp/notify_delete_server";
constexpr uint16_t ServerPort6 = 32100;
constexpr uint16_t ClientPort6 = 32200;
constexpr const char* MountPoint6 = "/tmp/mnt_notify_modify";
constexpr const char* CacheDir6 = "/tmp/notify_modify_cache";
constexpr const char* ServerRoot6 = "/tmp/notify_modify_server";

} // namespace

TEST(RemoteFileSystemTest, NotifyInvalEntryOnFileCreate) // NOLINT(readability-function-cognitive-complexity)
{
    std::filesystem::remove_all(ServerRoot4);
    std::filesystem::create_directories(std::string(ServerRoot4) + "/watched");
    PrepareTestDirectories(MountPoint4, CacheDir4);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort4, ServerRoot4, CacheDir4);
    });

    std::this_thread::sleep_for(10ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort4, MountPoint4, CacheDir4, ServerRoot4, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                const std::string watchedMount = std::string(mountPoint) + "/watched";

                // Initial ls: watched/ should be empty (also seeds serverInode for watched/).
                jprocess checkEmpty([&watchedMount](jprocess::stop_token /*s*/) -> bool {
                    return CountDirEntries(watchedMount) == 0;
                });
                if (!checkEmpty.join()) {
                    std::cerr << "[test] initial listing was not empty\n";
                    return false;
                }

                // Create a file on the server inside watched/.
                {
                    std::ofstream(ServerRoot4 + std::string("/watched/new_file.txt")) << "hello";
                }

                // Poll until the client mount reflects the new entry.
                constexpr auto Timeout = std::chrono::seconds(3);
                const auto deadline = std::chrono::steady_clock::now() + Timeout;
                jprocess poll([deadline, &watchedMount](jprocess::stop_token pollStop) -> bool {
                    while (std::chrono::steady_clock::now() < deadline && !pollStop.stop_requested()) {
                        if (CountDirEntries(watchedMount) == 1) {
                            return true;
                        }
                        std::this_thread::sleep_for(50ms);
                    }
                    return false;
                });
                return poll.join();
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint4);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "File created on server was not visible via FUSE mount within timeout";
}

TEST(RemoteFileSystemTest, NotifyInvalEntryOnFileDelete) // NOLINT(readability-function-cognitive-complexity)
{
    std::filesystem::remove_all(ServerRoot5);
    std::filesystem::create_directories(std::string(ServerRoot5) + "/watched");
    {
        std::ofstream(std::string(ServerRoot5) + "/watched/existing.txt") << "data";
    }
    PrepareTestDirectories(MountPoint5, CacheDir5);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort5, ServerRoot5, CacheDir5);
    });

    std::this_thread::sleep_for(10ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort5, MountPoint5, CacheDir5, ServerRoot5, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                const std::string watchedMount = std::string(mountPoint) + "/watched";

                // Initial ls: 1 entry, also seeds serverInode for watched/ and existing.txt.
                jprocess checkOne([&watchedMount](jprocess::stop_token /*s*/) -> bool {
                    return CountDirEntries(watchedMount) == 1;
                });
                if (!checkOne.join()) {
                    std::cerr << "[test] initial listing did not have 1 entry\n";
                    return false;
                }

                // Delete the file on the server.
                std::filesystem::remove(std::string(ServerRoot5) + "/watched/existing.txt");

                // Poll until the client mount reflects the deletion.
                constexpr auto Timeout = std::chrono::seconds(3);
                const auto deadline = std::chrono::steady_clock::now() + Timeout;
                jprocess poll([deadline, &watchedMount](jprocess::stop_token pollStop) -> bool {
                    while (std::chrono::steady_clock::now() < deadline && !pollStop.stop_requested()) {
                        if (CountDirEntries(watchedMount) == 0) {
                            return true;
                        }
                        std::this_thread::sleep_for(50ms);
                    }
                    return false;
                });
                return poll.join();
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint5);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "File deleted on server was not removed from FUSE mount within timeout";
}

TEST(RemoteFileSystemTest, NotifyInvalInodeOnFileModify) // NOLINT(readability-function-cognitive-complexity)
{
    constexpr size_t FileSize = 4096;
    std::filesystem::remove_all(ServerRoot6);
    std::filesystem::create_directories(std::string(ServerRoot6) + "/watched");
    {
        std::ofstream file(std::string(ServerRoot6) + "/watched/data.bin", std::ios::binary);
        const std::vector<char> zeros(FileSize, '\0');
        file.write(zeros.data(), static_cast<std::streamsize>(FileSize));
    }
    PrepareTestDirectories(MountPoint6, CacheDir6);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort6, ServerRoot6, CacheDir6);
    });

    std::this_thread::sleep_for(10ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort6, MountPoint6, CacheDir6, ServerRoot6, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                const std::string dataFile = std::string(mountPoint) + "/watched/data.bin";
                constexpr size_t FileSize = 4096;

                // Initial read: seeds serverInodes for watched/ and data.bin, verifies zeros.
                jprocess checkZeros([&dataFile](jprocess::stop_token /*s*/) -> bool {
                    std::ifstream file(dataFile, std::ios::binary);
                    if (!file) {
                        return false;
                    }
                    std::vector<char> buf(FileSize);
                    if (!file.read(buf.data(), static_cast<std::streamsize>(FileSize))) {
                        return false;
                    }
                    return buf[0] == '\0' && buf[FileSize - 1] == '\0';
                });
                if (!checkZeros.join()) {
                    std::cerr << "[test] initial content was not zeros\n";
                    return false;
                }

                // Overwrite the file with ones on the server.
                {
                    std::ofstream file(std::string(ServerRoot6) + "/watched/data.bin", std::ios::binary);
                    const std::vector<char> ones(FileSize, '\x01');
                    file.write(ones.data(), static_cast<std::streamsize>(FileSize));
                }

                // Poll until the client reads the new content.
                constexpr auto Timeout = std::chrono::seconds(3);
                const auto deadline = std::chrono::steady_clock::now() + Timeout;
                jprocess poll([deadline, &dataFile](jprocess::stop_token pollStop) -> bool {
                    while (std::chrono::steady_clock::now() < deadline && !pollStop.stop_requested()) {
                        std::ifstream file(dataFile, std::ios::binary);
                        if (file) {
                            std::vector<char> buf(FileSize);
                            if (file.read(buf.data(), static_cast<std::streamsize>(FileSize)) && buf[0] == '\x01') {
                                return true;
                            }
                        }
                        std::this_thread::sleep_for(100ms);
                    }
                    return false;
                });
                return poll.join();
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint6);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "Modified file content was not visible via FUSE mount within timeout";
}

namespace {

constexpr uint16_t ServerPort13 = 33500;
constexpr uint16_t ClientPort13 = 33600;
constexpr const char* MountPoint13 = "/tmp/mnt_name_cache";
constexpr const char* CacheDir13 = "/tmp/name_cache_cache";
constexpr const char* ServerRoot13 = "/tmp/name_cache_server";

bool NameCacheBody(const char* mountPoint)
{
    const std::filesystem::path mount = mountPoint;
    const std::filesystem::path server = ServerRoot13;

    // A lookup of a missing name is cached by the kernel as a negative entry;
    // a file created on the server behind the client's back must still show up.
    struct stat stbuf {};
    bool result = Check(stat((mount / "later").c_str(), &stbuf) != 0 && errno == ENOENT, "missing name is ENOENT");
    result = result && Check(stat((mount / "later").c_str(), &stbuf) != 0 && errno == ENOENT, "cached missing name is ENOENT");
    {
        std::ofstream(server / "later") << "made on the server";
    }
    result = result && Check(WaitForExists(mount / "later", true), "server-side create invalidates the negative entry");

    // The server does not send the client's own changes back, but only for the
    // moment it takes to read their inotify events: a later change to the same
    // name on the server must reach the client again.
    result = result && Check(CreateWith(mount / "own", "made by the client"), "create through the mount");
    result = result && Check(stat((mount / "own").c_str(), &stbuf) == 0, "own file is visible");
    std::this_thread::sleep_for(200ms);
    result = result && Check(std::filesystem::remove(server / "own"), "delete on the server");
    result = result && Check(WaitForExists(mount / "own", false), "server-side delete after an own create reaches the client");

    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

// Regression for the name cache: lookups of missing names are cached by the
// kernel, and the server skips the inotify echoes of the client's own changes.
TEST(RemoteFileSystemTest, NameCacheFollowsServerChanges)
{
    std::filesystem::remove_all(ServerRoot13);
    std::filesystem::create_directories(ServerRoot13);
    PrepareTestDirectories(MountPoint13, CacheDir13);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort13, ServerRoot13, CacheDir13);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort13, MountPoint13, CacheDir13, ServerRoot13, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return NameCacheBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint13);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "the client must see server-side creates and deletes despite the name cache";
}

namespace {

// The server watches a directory only when the client uses it. These were
// there before the client came.

constexpr uint16_t ServerPort17 = 34300;
constexpr uint16_t ClientPort17 = 34400;
constexpr const char* MountPoint17 = "/tmp/mnt_used_dirs";
constexpr const char* CacheDir17 = "/tmp/used_dirs_cache";
constexpr const char* ServerRoot17 = "/tmp/used_dirs_server";

bool UsedDirectoriesBody(const char* mountPoint)
{
    const std::filesystem::path mount = mountPoint;
    const std::filesystem::path server = ServerRoot17;
    bool result = SameContent(ReadWhole(mount / "a" / "b" / "file"), "old", "mount reads a/b/file");
    result = result && Check(CountDirEntries((mount / "a" / "b").string()) > 0, "list a/b");
    result = result && Check(WaitForExists(mount / "a" / "b" / "new", false), "a/b/new is not there yet");
    result = result && Check(WaitForExists(mount / "a" / "b" / "c" / "deep", false), "a/b/c/deep is not there yet");

    std::ofstream(server / "a" / "b" / "file") << "NEW";
    std::ofstream(server / "a" / "b" / "new") << "data";
    std::ofstream(server / "a" / "b" / "c" / "deep") << "data";
    result = result && Check(WaitForExists(mount / "a" / "b" / "new", true), "a/b/new appears");
    result = result && Check(WaitForExists(mount / "a" / "b" / "c" / "deep", true), "a/b/c/deep appears");
    // A lookup may find the new names before the notifications arrive.
    for (int i = 0; result && i < 50 && ReadWhole(mount / "a" / "b" / "file") != "NEW"; ++i) {
        std::this_thread::sleep_for(100ms);
    }
    result = result && SameContent(ReadWhole(mount / "a" / "b" / "file"), "NEW", "mount reads the changed a/b/file");

    // Another size, while the client has the file open. With the kernel's
    // writeback cache the kernel kept the old size.
    const int file = open((mount / "a" / "b" / "file").c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    result = result && Check(file >= 0, "open a/b/file");
    for (const std::string content : { "longer than before", "short" }) {
        std::ofstream(server / "a" / "b" / "file") << content;
        for (int i = 0; result && i < 50 && ReadWhole(mount / "a" / "b" / "file") != content; ++i) {
            std::this_thread::sleep_for(100ms);
        }
        struct stat opened {};
        result = Check(fstat(file, &opened) == 0 && std::cmp_equal(opened.st_size, content.size()), "fstat gives the new size") && result;
        result = SameContent(ReadWhole(mount / "a" / "b" / "file"), content, "mount reads the resized a/b/file") && result;
    }
    if (file >= 0) {
        close(file);
    }

    std::filesystem::rename(server / "a" / "b", server / "a" / "moved");
    result = result && Check(WaitForExists(mount / "a" / "moved" / "c" / "deep", true), "the renamed directory appears");
    result = result && Check(WaitForExists(mount / "a" / "moved" / "c" / "later", false), "a/moved/c/later is not there yet");
    std::ofstream(server / "a" / "moved" / "c" / "later") << "data";
    result = result && Check(WaitForExists(mount / "a" / "moved" / "c" / "later", true), "a change under the new path is seen");

    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, ChangesInUsedDirectoriesAreSeen)
{
    std::filesystem::remove_all(ServerRoot17);
    std::filesystem::create_directories(std::filesystem::path(ServerRoot17) / "a" / "b" / "c");
    std::ofstream(std::filesystem::path(ServerRoot17) / "a" / "b" / "file") << "old";
    PrepareTestDirectories(MountPoint17, CacheDir17);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort17, ServerRoot17, CacheDir17);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort17, MountPoint17, CacheDir17, ServerRoot17, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return UsedDirectoriesBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint17);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "changes made on the server in the directories the client uses must be seen";
}

#endif // __linux__
