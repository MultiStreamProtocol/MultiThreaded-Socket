#include <gtest/gtest.h>

#ifdef __linux__

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <dirent.h>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stop_token>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <sys/types.h>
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
using FastTransport::Test::CountDirEntries;
using FastTransport::Test::CreateTestFileAt;
using FastTransport::Test::LazyUnmountAt;
using FastTransport::Test::PrepareTestDirectories;
using FastTransport::Test::RunClientWithNotify;
using FastTransport::Test::RunServer;
using FastTransport::Test::RunServerWithInotify;

namespace {

// Functional repro for the kernel-pinned-Leaf lifetime race: real server +
// client + FUSE mount. The server churns files in a watched directory;
// InotifyWatcherJob propagates each delete via NotifyInvalEntry →
// Leaf::RemoveChild on the client. In parallel, a reader process opens/stats
// entries on the mount, which drives fuse_lookup → Leaf::AddRef.
//
// Originally this exercised a UAF where RemoveChild dropped a Leaf still
// referenced by the kernel; the current ownership model (shared_ptr children
// map + _selfPin captured by the first AddRef) keeps the Leaf alive across
// the gap. The test stays in the suite as a regression guard — TSan must see
// no race on Leaf state across the lookup/RemoveChild interleaving, and ASan
// must report no leaks (the dtor's DropPinsRecursively breaks any leftover
// self-reference cycles).

constexpr uint16_t ServerPort7 = 32300;
constexpr uint16_t ClientPort7 = 32400;
constexpr const char* MountPoint7 = "/tmp/mnt_leaf_lifetime";
constexpr const char* CacheDir7 = "/tmp/leaf_lifetime_cache";
constexpr const char* ServerRoot7 = "/tmp/leaf_lifetime_server";
constexpr int LeafLifetimeFilesPerRound = 8;
constexpr int LeafLifetimeRounds = 6;
constexpr int LeafLifetimeReaderIterations = 80;

bool LeafLifetimeReaderLoop(const std::string& watchedMount)
{
    for (int it = 0; it < LeafLifetimeReaderIterations; ++it) {
        DIR* dir = opendir(watchedMount.c_str());
        if (dir == nullptr) {
            continue;
        }
        while (struct dirent* dent = readdir(dir)) { // NOLINT(concurrency-mt-unsafe)
            // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-array-to-pointer-decay,hicpp-no-array-decay)
            const std::string_view name(dent->d_name);
            if (name == "." || name == "..") {
                continue;
            }
            struct stat statBuf {};
            const std::string fullPath = watchedMount + "/" + std::string(name);
            stat(fullPath.c_str(), &statBuf);
        }
        closedir(dir);
        std::this_thread::sleep_for(5ms);
    }
    return true;
}

bool LeafLifetimeMutatorLoop(const std::string& watchedServer)
{
    for (int round = 0; round < LeafLifetimeRounds; ++round) {
        for (int i = 0; i < LeafLifetimeFilesPerRound; ++i) {
            std::ofstream(watchedServer + "/f" + std::to_string(i) + ".txt") << "x";
        }
        std::this_thread::sleep_for(20ms);
        for (int i = 0; i < LeafLifetimeFilesPerRound; ++i) {
            std::filesystem::remove(watchedServer + "/f" + std::to_string(i) + ".txt");
        }
        std::this_thread::sleep_for(20ms);
    }
    return true;
}

bool LeafLifetimeRaceBody(const char* mountPoint)
{
    const std::string watchedMount = std::string(mountPoint) + "/watched";
    const std::string watchedServer = std::string(ServerRoot7) + "/watched";

    // Warmup: ls watched/ so the server records its serverInode (otherwise
    // NotifyInvalEntry from inotify cannot resolve to a client Leaf and
    // RemoveChild is never called → no race window opens).
    jprocess warmup([&watchedMount](jprocess::stop_token /*s*/) -> bool {
        return CountDirEntries(watchedMount) >= 1;
    });
    if (!warmup.join()) {
        std::cerr << "[test] warmup ls failed\n";
        return false;
    }

    // Reader: bounded ls+stat — drives fuse_lookup → AddRef.
    jprocess reader([&watchedMount](jprocess::stop_token /*s*/) -> bool {
        return LeafLifetimeReaderLoop(watchedMount);
    });

    // Mutator: bounded server-side churn — fires inotify → NotifyInvalEntry →
    // Leaf::RemoveChild on the client _mainQueue.
    jprocess mutator([&watchedServer](jprocess::stop_token /*s*/) -> bool {
        return LeafLifetimeMutatorLoop(watchedServer);
    });

    const bool mutatorOk = mutator.join();
    const bool readerOk = reader.join();
    return mutatorOk && readerOk;
}

} // namespace

TEST(RemoteFileSystemTest, LeafLifetimeRaceUnderChurn)
{
    // Bounded reader + bounded mutator (each in its own jprocess) running in
    // parallel: they self-terminate on iteration count, so by the time `body`
    // returns no FUSE syscall is in flight on the mount and the standard
    // RunClientWithNotify teardown (UnmountAt + scheduler.Wait + reset) drains
    // cleanly — same shape as NotifyInvalEntryOnFileDelete and
    // ParallelListAndReadFiles which already work in this codebase.
    std::filesystem::remove_all(ServerRoot7);
    std::filesystem::create_directories(std::string(ServerRoot7) + "/watched");
    {
        std::ofstream(std::string(ServerRoot7) + "/watched/anchor.txt") << "x";
    }
    PrepareTestDirectories(MountPoint7, CacheDir7);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServerWithInotify(stop, ServerPort7, ServerRoot7, CacheDir7);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort7, MountPoint7, CacheDir7, ServerRoot7, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return LeafLifetimeRaceBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(60s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        std::cerr << "[shutdown] leaf-lifetime deadline exceeded\n";
        stopSource.request_stop();
        LazyUnmountAt(MountPoint7);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "LeafLifetime race churn test did not complete cleanly";
}

namespace {

// Regression test for the RemoteFileHandle UAF (see RemoteFileHandleRegistry.hpp):
// the server schedules Reads on a disk queue while Releases run on the main
// queue, so a Release that lands between a Read's main-queue allocation phase
// and its disk-queue execution phase used to free the handle the disk thread
// was about to dereference. Many concurrent open/pread/close cycles on the
// same file maximise overlap between in-flight Reads and Releases for the
// SAME RemoteFileHandle. Under TSan/ASan this exercises the registry's
// Acquire/Take handoff; any regression that drops a handle while a Read is
// mid-flight surfaces as a UAF or a data race.

constexpr uint16_t ServerPort8 = 32500;
constexpr uint16_t ClientPort8 = 32600;
constexpr const char* MountPoint8 = "/tmp/mnt_read_release";
constexpr const char* CacheDir8 = "/tmp/read_release_cache";
constexpr const char* ServerRoot8 = "/tmp/read_release_server";
constexpr const char* ReadReleaseFileName = "data.bin";
constexpr size_t ReadReleaseFileSize = 8ULL * 1024 * 1024; // 8 MB — large enough that a pread spans several disk-queue dispatches.
constexpr int ReadReleaseWorkerCount = 4;
constexpr int ReadReleaseIterations = 20;

bool ReadReleaseWorkerLoop(const std::string& mountFile)
{
    // Each iteration: open → pread (forces a server-side Read on the disk
    // queue) → close (server-side Release on the main queue). The fd lives
    // only for the duration of the pread, so the Release frequently races
    // the Read's disk-thread execution.
    std::vector<char> buf(64UL * 1024);
    for (int it = 0; it < ReadReleaseIterations; ++it) {
        const int fileDescriptor = open(mountFile.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
        if (fileDescriptor < 0) {
            std::cerr << "[test] open failed: " << std::strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            return false;
        }
        // Read from a pseudo-random offset so kernel page-cache hits don't
        // short-circuit the FUSE round-trip on every iteration.
        const auto offset = static_cast<off_t>((static_cast<size_t>(it) * 131072) % (ReadReleaseFileSize - buf.size()));
        const ssize_t got = pread(fileDescriptor, buf.data(), buf.size(), offset);
        if (got < 0) {
            std::cerr << "[test] pread failed: " << std::strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            close(fileDescriptor);
            return false;
        }
        // Close immediately — Release lands on the server while the Read
        // reply is still being assembled / drained.
        if (close(fileDescriptor) != 0) {
            std::cerr << "[test] close failed: " << std::strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            return false;
        }
    }
    return true;
}

bool ReadReleaseRaceBody(const char* mountPoint)
{
    const std::string mountFile = std::string(mountPoint) + "/" + ReadReleaseFileName;

    // Warmup: a single open/stat seeds the server-side Leaf so all worker
    // opens hit a steady-state path.
    {
        jprocess warmup([&mountFile](jprocess::stop_token /*s*/) -> bool {
            struct stat statBuf {};
            return stat(mountFile.c_str(), &statBuf) == 0 && std::cmp_equal(statBuf.st_size, ReadReleaseFileSize);
        });
        if (!warmup.join()) {
            std::cerr << "[test] read_release warmup stat failed\n";
            return false;
        }
    }

    std::vector<std::jthread> workers;
    workers.reserve(ReadReleaseWorkerCount);
    std::atomic<int> failures { 0 };
    for (int idx = 0; idx < ReadReleaseWorkerCount; ++idx) {
        workers.emplace_back([&mountFile, &failures] {
            if (!ReadReleaseWorkerLoop(mountFile)) {
                failures.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& thread : workers) {
        thread.join();
    }
    // Drain any in-flight Release responses still being routed back through
    // the client → unmount before they land would trip FUSE_ASSERT_REPLY on
    // an already-torn-down session.
    std::this_thread::sleep_for(500ms);
    return failures.load(std::memory_order_relaxed) == 0;
}

} // namespace

TEST(RemoteFileSystemTest, ReadReleaseRaceUnderChurn)
{
    std::filesystem::remove_all(ServerRoot8);
    std::filesystem::create_directories(ServerRoot8);
    CreateTestFileAt(std::filesystem::path(ServerRoot8) / ReadReleaseFileName, ReadReleaseFileSize, 7);
    PrepareTestDirectories(MountPoint8, CacheDir8);

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServer(stop, ServerPort8, ServerRoot8, CacheDir8);
    });

    std::this_thread::sleep_for(50ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        RunClientWithNotify(stop, ClientPort8, MountPoint8, CacheDir8, ServerRoot8, stopSource, testResult,
            [](std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/, const char* mountPoint) -> bool {
                return ReadReleaseRaceBody(mountPoint);
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(120s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }
    if (!stopSource.stop_requested()) {
        std::cerr << "[shutdown] read_release deadline exceeded\n";
        stopSource.request_stop();
        LazyUnmountAt(MountPoint8);
    }
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "Read/Release race churn test did not complete cleanly";
}

#endif // __linux__
