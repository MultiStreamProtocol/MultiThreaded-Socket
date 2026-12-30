#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <utility>

#include "FileHelpers.hpp"
#include "FileTree.hpp"
#include "MountHelpers.hpp"
#include "RemoteServers.hpp"
#include "TestTime.hpp"

using namespace std::chrono_literals;
using FastTransport::Test::Check;
using FastTransport::Test::CreateWith;
using FastTransport::Test::FuseBlockSize;
using FastTransport::Test::LazyUnmountAt;
using FastTransport::Test::ListsName;
using FastTransport::Test::PrepareTestDirectories;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RestartSetup;
using FastTransport::Test::RunClientWithNotify;
using FastTransport::Test::RunServer;
using FastTransport::Test::RunServerWithInotify;
using FastTransport::Test::RunWithRestartableServer;
using FastTransport::Test::SameContent;
using FastTransport::Test::StatusOf;
using FastTransport::Test::SyncFile;
using FastTransport::Test::WaitForExists;
using FastTransport::Test::WaitOnServer;
using FastTransport::Test::WriteAll;

namespace {

// Opening an existing file for writing and writing through it must change the
// server file. Before the remote write path, such a write went to the local
// passthrough FuseWriteBuf, which treats fileInfo->fh as an fd although for the
// remote mount it holds a FileHandle*. Read-only opens keep working.

constexpr uint16_t ServerPort9 = 32700;
constexpr uint16_t ClientPort9 = 32800;
constexpr const char* MountPoint9 = "/tmp/mnt_write_open";
constexpr const char* CacheDir9 = "/tmp/write_open_cache";
constexpr const char* ServerRoot9 = "/tmp/write_open_server";

bool WriteOpenBody(const char* mountPoint)
{
    const std::string mountFile = std::string(mountPoint) + "/file.txt";
    const std::filesystem::path serverFile = std::filesystem::path(ServerRoot9) / "file.txt";
    bool result = true;
    for (const auto& [flags, data] : { std::pair { O_WRONLY, "HE" }, std::pair { O_RDWR, "HELLO" } }) {
        const int fileDescriptor = open(mountFile.c_str(), flags | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        if (fileDescriptor < 0) {
            std::cerr << "[test] open for write failed, flags=" << flags << ": " << std::strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            result = false;
            continue;
        }
        const auto size = static_cast<ssize_t>(std::strlen(data));
        if (write(fileDescriptor, data, static_cast<size_t>(size)) != size) {
            std::cerr << "[test] write failed, flags=" << flags << ": " << std::strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            result = false;
        }
        result = fsync(fileDescriptor) == 0 && result;
        close(fileDescriptor);
        std::ifstream stream(serverFile);
        std::string content;
        stream >> content;
        const std::string expected = std::string(data) + std::string("hello").substr(static_cast<size_t>(size));
        if (content != expected) {
            std::cerr << "[test] server file after write, flags=" << flags << ": \"" << content << "\", expected \"" << expected << "\"\n";
            result = false;
        }
    }

    const int fileDescriptor = open(mountFile.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    if (fileDescriptor < 0) {
        std::cerr << "[test] read-only open failed: " << std::strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
        return false;
    }
    std::array<char, 5> buffer {};
    const ssize_t got = read(fileDescriptor, buffer.data(), buffer.size());
    close(fileDescriptor);
    result = result && got == 5 && std::string(buffer.data(), buffer.size()) == "HELLO";

    std::this_thread::sleep_for(500ms); // let the release reply drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, OpenForWriteWritesServerFile)
{
    std::filesystem::remove_all(ServerRoot9);
    std::filesystem::create_directories(ServerRoot9);
    std::ofstream(std::filesystem::path(ServerRoot9) / "file.txt") << "hello";
    PrepareTestDirectories(MountPoint9, CacheDir9);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServer(stop, ServerPort9, ServerRoot9, CacheDir9);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort9, MountPoint9, CacheDir9, ServerRoot9, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return WriteOpenBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(60s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        std::cerr << "[shutdown] write_open deadline exceeded\n";
        stopSource.request_stop();
        LazyUnmountAt(MountPoint9);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "a write through a file opened for writing must reach the server file";
}

namespace {

constexpr uint16_t ServerPort10 = 32900;
constexpr uint16_t ClientPort10 = 33000;
constexpr const char* MountPoint10 = "/tmp/mnt_metadata_ops";
constexpr const char* CacheDir10 = "/tmp/metadata_ops_cache";
constexpr const char* ServerRoot10 = "/tmp/metadata_ops_server";

// mkdir, create, setattr, readdir, unlink and rmdir through the mount; each
// change must reach the server's directory.
bool MetadataOpsBody(const char* mountPoint) // NOLINT(readability-function-cognitive-complexity)
{
    const std::filesystem::path mount(mountPoint);
    const std::filesystem::path server(ServerRoot10);
    constexpr mode_t DirMode = 0750;
    constexpr mode_t FileMode = 0640;
    constexpr mode_t PermissionBits = 07777;
    constexpr time_t MTime = 2000;

    bool result = Check(mkdir((mount / "dir").c_str(), DirMode) == 0, "mkdir");
    struct stat serverStat {};
    result = result && Check(SyncFile(mount), "fsync the root");
    result = result && Check(stat((server / "dir").c_str(), &serverStat) == 0 && S_ISDIR(serverStat.st_mode), "server dir exists"); // NOLINT(bugprone-signed-bitwise)
    result = result && Check((serverStat.st_mode & PermissionBits) == DirMode, "server dir mode"); // NOLINT(bugprone-signed-bitwise)

    const int file = open((mount / "dir" / "file").c_str(), O_CREAT | O_WRONLY | O_CLOEXEC, FileMode); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    result = result && Check(file >= 0, "create");
    if (file >= 0) {
        close(file);
    }
    result = result && Check(SyncFile(mount / "dir"), "fsync dir");
    result = result && Check(stat((server / "dir" / "file").c_str(), &serverStat) == 0 && S_ISREG(serverStat.st_mode), "server file exists"); // NOLINT(bugprone-signed-bitwise)
    result = result && Check((serverStat.st_mode & PermissionBits) == FileMode, "server file mode"); // NOLINT(bugprone-signed-bitwise)
    result = result && Check(ListsName(mount / "dir", "file"), "readdir lists the new file");

    const std::array<timespec, 2> times { timespec { .tv_sec = 1000, .tv_nsec = 0 }, timespec { .tv_sec = MTime, .tv_nsec = 0 } };
    result = result && Check(utimensat(AT_FDCWD, (mount / "dir" / "file").c_str(), times.data(), 0) == 0, "utimensat");
    result = result && Check(SyncFile(mount / "dir"), "fsync dir");
    result = result && Check(stat((server / "dir" / "file").c_str(), &serverStat) == 0 && serverStat.st_mtim.tv_sec == MTime, "server mtime");

    result = result && Check(unlink((mount / "dir" / "file").c_str()) == 0, "unlink");
    result = result && Check(WaitOnServer(server / "dir" / "file", false), "server file removed");
    struct stat mountStat {};
    result = result && Check(stat((mount / "dir" / "file").c_str(), &mountStat) != 0 && errno == ENOENT, "unlinked file is gone");
    result = result && Check(!ListsName(mount / "dir", "file"), "readdir drops the unlinked file");

    result = result && Check(rmdir((mount / "dir").c_str()) == 0, "rmdir");
    result = result && Check(WaitOnServer(server / "dir", false), "server dir removed");

    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, MetadataOperationsReachServer)
{
    std::filesystem::remove_all(ServerRoot10);
    std::filesystem::create_directories(ServerRoot10);
    PrepareTestDirectories(MountPoint10, CacheDir10);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort10, ServerRoot10, CacheDir10);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort10, MountPoint10, CacheDir10, ServerRoot10, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return MetadataOpsBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(60s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        std::cerr << "[shutdown] metadata_ops deadline exceeded\n";
        stopSource.request_stop();
        LazyUnmountAt(MountPoint10);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "mkdir/create/setattr/unlink/rmdir through the mount must change the server directory";
}

namespace {

// Writes through the mount: create, overwrite, a write larger than one FUSE
// request, O_APPEND, truncate. Each change must reach the server file, and a
// read through the mount after it must see the new data even if the old data
// was cached on the client, with the server's mtime and ctime.

constexpr uint16_t ServerPort11 = 33100;
constexpr uint16_t ClientPort11 = 33200;
constexpr const char* MountPoint11 = "/tmp/mnt_write_ops";
constexpr const char* CacheDir11 = "/tmp/write_ops_cache";
constexpr const char* ServerRoot11 = "/tmp/write_ops_server";

bool WriteOpsBody(const char* mountPoint) // NOLINT(readability-function-cognitive-complexity)
{
    const std::filesystem::path mountFile = std::filesystem::path(mountPoint) / "file";
    const std::filesystem::path serverFile = std::filesystem::path(ServerRoot11) / "file";
    constexpr mode_t FileMode = 0644;
    constexpr size_t LargeSize = 300UL * 1024; // more than one 128 KiB FUSE write

    int file = open(mountFile.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, FileMode); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    bool result = Check(file >= 0, "create for writing");
    result = result && Check(WriteAll(file, "hello world", 0), "write");
    result = result && SameContent(ReadWhole(mountFile), "hello world", "read back through the mount");
    // The data is cached on the client now; overwrite part of it.
    result = result && Check(WriteAll(file, "HELLO", 0), "overwrite");
    result = result && Check(fsync(file) == 0, "fsync");
    result = result && SameContent(ReadWhole(serverFile), "HELLO world", "server sees the overwrite");
    result = result && SameContent(ReadWhole(mountFile), "HELLO world", "mount sees the overwrite, not cached data");

    std::string large(LargeSize, '\0');
    for (size_t i = 0; i < large.size(); ++i) {
        large[i] = static_cast<char>('a' + (i % 26));
    }
    result = result && Check(WriteAll(file, large, 0), "large write");
    result = result && Check(fsync(file) == 0, "fsync after the large write");
    result = result && SameContent(ReadWhole(serverFile), large, "server has the large write");
    result = result && SameContent(ReadWhole(mountFile), large, "mount reads the large write");
    if (file >= 0) {
        close(file);
    }

    file = open(mountFile.c_str(), O_WRONLY | O_APPEND | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    result = result && Check(file >= 0, "open O_APPEND");
    result = result && Check(write(file, "tail", 4) == 4, "append");
    result = result && Check(fsync(file) == 0, "fsync after the append");
    if (file >= 0) {
        close(file);
    }
    result = result && SameContent(ReadWhole(serverFile), large + "tail", "server has the appended data");
    result = result && SameContent(ReadWhole(mountFile), large + "tail", "mount reads the appended data");

    result = result && Check(truncate(mountFile.c_str(), 5) == 0, "truncate");
    result = result && Check(SyncFile(mountFile), "fsync");
    result = result && SameContent(ReadWhole(serverFile), "abcde", "server file truncated");
    result = result && SameContent(ReadWhole(mountFile), "abcde", "mount reads the truncated file");

    struct stat mountStat {};
    struct stat serverStat {};
    result = result && Check(stat(mountFile.c_str(), &mountStat) == 0 && stat(serverFile.c_str(), &serverStat) == 0, "stat");
    result = result && Check(mountStat.st_size == 5, "mount size after truncate");
    result = result && Check(mountStat.st_mtim.tv_sec == serverStat.st_mtim.tv_sec && mountStat.st_mtim.tv_nsec == serverStat.st_mtim.tv_nsec, "mtime is the server's");
    // Nobody can set a ctime: the client shows when it made the change.
    result = result && Check(std::abs(mountStat.st_ctim.tv_sec - serverStat.st_ctim.tv_sec) <= 1, "ctime is about the server's");
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, WritesReachServer)
{
    std::filesystem::remove_all(ServerRoot11);
    std::filesystem::create_directories(ServerRoot11);
    PrepareTestDirectories(MountPoint11, CacheDir11);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort11, ServerRoot11, CacheDir11);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort11, MountPoint11, CacheDir11, ServerRoot11, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return WriteOpsBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(60s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        std::cerr << "[shutdown] write_ops deadline exceeded\n";
        stopSource.request_stop();
        LazyUnmountAt(MountPoint11);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "writes, appends and truncates through the mount must reach the server and read back";
}

namespace {

// rename through the mount: to another directory, over an existing file,
// RENAME_NOREPLACE and RENAME_EXCHANGE. The server directory must change the
// same way, and the mount must read the data under the new names, even data
// it had cached under the old one.

constexpr uint16_t ServerPort12 = 33300;
constexpr uint16_t ClientPort12 = 33400;
constexpr const char* MountPoint12 = "/tmp/mnt_rename_ops";
constexpr const char* CacheDir12 = "/tmp/rename_ops_cache";
constexpr const char* ServerRoot12 = "/tmp/rename_ops_server";

bool RenameOpsBody(const char* mountPoint) // NOLINT(readability-function-cognitive-complexity)
{
    const std::filesystem::path mount = mountPoint;
    const std::filesystem::path server = ServerRoot12;
    constexpr mode_t DirMode = 0755;

    bool result = Check(mkdir((mount / "a").c_str(), DirMode) == 0 && mkdir((mount / "b").c_str(), DirMode) == 0, "mkdir");
    result = result && Check(CreateWith(mount / "a" / "f", "first"), "create a/f");
    result = result && SameContent(ReadWhole(mount / "a" / "f"), "first", "read a/f (now cached)");

    result = result && Check(rename((mount / "a" / "f").c_str(), (mount / "b" / "g").c_str()) == 0, "rename a/f -> b/g");
    // That of the root would not wait for a change in another directory.
    result = result && Check(SyncFile(mount / "b"), "fsync b");
    result = result && Check(!std::filesystem::exists(server / "a" / "f"), "server a/f gone");
    result = result && SameContent(ReadWhole(server / "b" / "g"), "first", "server b/g");
    struct stat mountStat {};
    result = result && Check(stat((mount / "a" / "f").c_str(), &mountStat) != 0 && errno == ENOENT, "mount a/f gone");
    result = result && SameContent(ReadWhole(mount / "b" / "g"), "first", "mount reads b/g");
    result = result && Check(!ListsName(mount / "a", "f") && ListsName(mount / "b", "g"), "readdir sees the move");

    result = result && Check(CreateWith(mount / "b" / "h", "second"), "create b/h");
    result = result && Check(rename((mount / "b" / "g").c_str(), (mount / "b" / "h").c_str()) == 0, "rename over b/h");
    result = result && Check(SyncFile(mount / "b"), "fsync b");
    result = result && SameContent(ReadWhole(server / "b" / "h"), "first", "server b/h replaced");
    result = result && SameContent(ReadWhole(mount / "b" / "h"), "first", "mount reads the replaced b/h");

    result = result && Check(CreateWith(mount / "b" / "x", "third"), "create b/x");
    result = result && Check(renameat2(AT_FDCWD, (mount / "b" / "x").c_str(), AT_FDCWD, (mount / "b" / "h").c_str(), RENAME_NOREPLACE) != 0 && errno == EEXIST, "RENAME_NOREPLACE fails with EEXIST");
    result = result && Check(renameat2(AT_FDCWD, (mount / "b" / "x").c_str(), AT_FDCWD, (mount / "b" / "h").c_str(), RENAME_EXCHANGE) == 0, "RENAME_EXCHANGE");
    result = result && SameContent(ReadWhole(server / "b" / "h"), "third", "server b/h exchanged");
    result = result && SameContent(ReadWhole(server / "b" / "x"), "first", "server b/x exchanged");
    result = result && SameContent(ReadWhole(mount / "b" / "h"), "third", "mount b/h exchanged");
    result = result && SameContent(ReadWhole(mount / "b" / "x"), "first", "mount b/x exchanged");

    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, RenameReachesServer)
{
    std::filesystem::remove_all(ServerRoot12);
    std::filesystem::create_directories(ServerRoot12);
    PrepareTestDirectories(MountPoint12, CacheDir12);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort12, ServerRoot12, CacheDir12);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort12, MountPoint12, CacheDir12, ServerRoot12, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return RenameOpsBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(60s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        std::cerr << "[shutdown] rename_ops deadline exceeded\n";
        stopSource.request_stop();
        LazyUnmountAt(MountPoint12);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "rename through the mount must move the server file and read back under the new name";
}

namespace {

// Truncating through the mount, down and then up: the reads see the kept
// head, zeros where the file was cut (the client answers them without the
// server) and what is written there afterwards; the server file agrees.

constexpr uint16_t ServerPort15 = 33900;
constexpr uint16_t ClientPort15 = 34000;
constexpr const char* MountPoint15 = "/tmp/mnt_truncate_zeros";
constexpr const char* CacheDir15 = "/tmp/truncate_zeros_cache";
constexpr const char* ServerRoot15 = "/tmp/truncate_zeros_server";

bool TruncateZerosBody(const char* mountPoint) // NOLINT(readability-function-cognitive-complexity)
{
    const std::filesystem::path mount = mountPoint;
    const std::filesystem::path server = ServerRoot15;
    constexpr off_t Block = FuseBlockSize;
    constexpr off_t Head = Block + 1000;
    constexpr off_t Grown = 5 * Block;
    const std::string data(static_cast<size_t>(4 * Block), 'a');

    bool result = Check(CreateWith(mount / "f", data), "create f");
    result = result && SameContent(ReadWhole(mount / "f"), data, "read f (now cached)");
    result = result && Check(truncate((mount / "f").c_str(), Head) == 0, "truncate down");
    result = result && Check(truncate((mount / "f").c_str(), Grown) == 0, "truncate up");

    std::string expected = data.substr(0, static_cast<size_t>(Head));
    expected.resize(static_cast<size_t>(Grown), '\0');
    result = result && SameContent(ReadWhole(mount / "f"), expected, "mount reads the head and zeros");
    result = result && SameContent(ReadWhole(server / "f"), expected, "server file after the truncates");

    const int file = open((mount / "f").c_str(), O_WRONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    result = result && Check(file >= 0, "open f");
    const std::string patch(100, 'p');
    constexpr off_t PatchAt = (3 * Block) + 17;
    result = result && Check(WriteAll(file, patch, PatchAt), "write into the zeros");
    if (file >= 0) {
        close(file);
    }
    std::ranges::copy(patch, expected.begin() + PatchAt);
    result = result && SameContent(ReadWhole(mount / "f"), expected, "mount reads the patch among the zeros");
    result = result && SameContent(ReadWhole(server / "f"), expected, "server file after the patch");

    std::this_thread::sleep_for(500ms); // let the release/forget replies drain before unmount
    return result;
}

} // namespace

TEST(RemoteFileSystemTest, TruncateReadsZeros)
{
    std::filesystem::remove_all(ServerRoot15);
    std::filesystem::create_directories(ServerRoot15);
    PrepareTestDirectories(MountPoint15, CacheDir15);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort15, ServerRoot15, CacheDir15);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort15, MountPoint15, CacheDir15, ServerRoot15, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return TruncateZerosBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(30s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        LazyUnmountAt(MountPoint15);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "reads after truncating down and up must see the head, zeros and later writes";
}

// Regression: the server went to an open directory by its name, also when that
// was another one's: fstat told of the other directory, fchmod changed it.
TEST(ReplacedDirectoryTest, OpenOneIsNotTheNewOne)
{
    RunWithRestartableServer("replaced_directory", 50800, {
                                                              [](RestartSetup& setup) {
                                                                  const auto& mount = setup.mount;
                                                                  bool result = Check(mkdir((mount / "new").c_str(), 0755) == 0 && mkdir((mount / "old").c_str(), 0755) == 0 && mkdir((mount / "removed").c_str(), 0755) == 0, "mkdir");
                                                                  const int old = open((mount / "old").c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
                                                                  const int removed = open((mount / "removed").c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
                                                                  result = Check(old >= 0 && removed >= 0, "open") && result;
                                                                  result = Check(rename((mount / "new").c_str(), (mount / "old").c_str()) == 0 && rmdir((mount / "removed").c_str()) == 0, "rename and rmdir") && result;

                                                                  struct stat status {};
                                                                  result = Check(fstat(old, &status) == 0 && status.st_nlink == 0, "the replaced one has no links") && result;
                                                                  result = Check(fstat(removed, &status) == 0 && status.st_nlink == 0, "nor has the removed one") && result;
                                                                  result = Check(fchmod(old, 0700) == 0 && fstat(old, &status) == 0 && (status.st_mode & 0777U) == 0700U, "fchmod") && result;
                                                                  result = Check(SyncFile(mount) && (StatusOf(setup.server / "old").st_mode & 0777U) == 0755U, "the new one stays as it was") && result;
                                                                  close(old);
                                                                  close(removed);
                                                                  return result;
                                                              },
                                                          });
}

// Regression: the client was not told the number of a device.
TEST(NewNodeTest, DeviceKeepsItsNumber)
{
    RunWithRestartableServer("device_number", 51100, {
                                                         [](RestartSetup& setup) {
                                                             const auto& mount = setup.mount;
                                                             const dev_t device = makedev(7, 300);
                                                             bool result = Check(mknod((mount / "own").c_str(), S_IFBLK | 0600, device) == 0 && mknod((setup.server / "other").c_str(), S_IFCHR | 0600, device) == 0 && WaitForExists(mount / "other", true), "mknod"); // NOLINT(bugprone-signed-bitwise)
                                                             result = Check(StatusOf(setup.server / "own").st_rdev == device, "on the server") && result;
                                                             result = Check(StatusOf(mount / "own").st_rdev == device && StatusOf(mount / "other").st_rdev == device, "in the entry") && result;
                                                             // The server is asked for the attributes, then the client has them.
                                                             result = Check(chmod((mount / "own").c_str(), 0640) == 0 && StatusOf(mount / "own").st_rdev == device, "after chmod") && result;
                                                             std::this_thread::sleep_for(1500ms);
                                                             return Check(StatusOf(mount / "own").st_rdev == device && StatusOf(mount / "other").st_rdev == device, "asked again") && result;
                                                         },
                                                     });
}

#endif // __linux__
