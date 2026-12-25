#include "FuseRequestTracker.hpp"
#include "TestPacketBuffers.hpp"
#include "TestTime.hpp"
#include "UdpProxy.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <linux/limits.h>
#include <optional>
#include <random>
#include <set>
#include <spawn.h>
#include <stop_token>
#include <string>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/wait.h>
#include <sys/xattr.h>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <utility>
#include <vector>

#include "jprocess.hpp"

#include "ChangeJournal.hpp"
#include "ClientMessageTypeReadJob.hpp"
#include "ClientTaskScheduler.hpp"
#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"
#include "HeaderTypes.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPacket.hpp"
#include "InotifyWatcherJob.hpp"
#include "Logger.hpp"
#include "Packet.hpp"
#include "ServerMessageTypeReadJob.hpp"
#include "ServerTaskScheduler.hpp"
#include "UDPQueue.hpp"
#include "UnsyncedChanges.hpp"

using namespace std::chrono_literals;
using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::ConnectionAddr;
using FastTransport::Protocol::FastTransportContext;
using FastTransport::Protocol::IConnection;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MaxPayloadSize;
using FastTransport::Protocol::Packet;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::ClientMessageTypeReadJob;
using FastTransport::TaskQueue::ClientTaskScheduler;
using FastTransport::TaskQueue::RemoteFileSystem;
using FastTransport::TaskQueue::ServerMessageTypeReadJob;
using FastTransport::TaskQueue::ServerTaskScheduler;

namespace {

constexpr uint16_t ServerPort = 31100;
constexpr uint16_t ClientPort = 31200;
constexpr size_t TestFileSize = 100ULL * 1024 * 1024; // 100 MB
constexpr const char* TestFilePath = "/tmp/rfs_test_file.bin";
constexpr const char* TestFileName = "rfs_test_file.bin";
constexpr const char* MountPoint = "/tmp/mnt_rfs_test";
constexpr const char* CacheDir = "/tmp/rfs_test_cache";
constexpr const char* CopyFilePath = "/tmp/rfs_test_copy.bin";
constexpr const char* Copy2FilePath = "/tmp/rfs_test_copy2.bin";

constexpr uint16_t ServerPort2 = 31300;
constexpr uint16_t ClientPort2 = 31400;
constexpr const char* MountPoint2 = "/tmp/mnt_rfs_test2";
constexpr const char* CacheDir2 = "/tmp/rfs_test_cache2";

constexpr uint16_t ServerPort3 = 31500;
constexpr uint16_t ClientPort3 = 31600;
constexpr const char* MountPoint3 = "/tmp/mnt_rfs_test3";
constexpr const char* CacheDir3 = "/tmp/rfs_test_cache3";

// Directory structure for multi-process test:
// /tmp/rfs_test_tree/
//   ├── subdir_a/
//   │   └── file_a.bin   (600 MB)
//   ├── subdir_b/
//   │   └── file_b.bin   (300 MB)
//   └── file_root.bin    (300 MB)
constexpr const char* TestTreeRoot = "/tmp/rfs_test_tree";
constexpr size_t FileASize = 600ULL * 1024 * 1024;
constexpr size_t FileBSize = 300ULL * 1024 * 1024;
constexpr size_t FileRootSize = 300ULL * 1024 * 1024;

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

// Block size must match Leaf::BlockSize (101 * 1300)
constexpr size_t FuseBlockSize = 101UL * 1300UL;

// ── file creation ─────────────────────────────────────────────────────────────

void CreateTestFile()
{
    std::ofstream file(TestFilePath, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(file) << "Failed to create test file: " << TestFilePath;
    constexpr size_t ChunkSize = 1024UL * 1024UL;
    std::vector<char> chunk(ChunkSize);
    for (size_t i = 0; i < TestFileSize / ChunkSize; ++i) {
        for (size_t j = 0; j < ChunkSize; ++j) {
            chunk[j] = static_cast<char>(((i * ChunkSize) + j) % 256);
        }
        file.write(chunk.data(), static_cast<std::streamsize>(ChunkSize));
    }
}

void CreateTestFileAt(const std::filesystem::path& path, size_t size, char seed)
{
    std::filesystem::create_directories(path.parent_path());
    std::ofstream file(path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(file) << "Failed to create test file: " << path;
    constexpr size_t ChunkSize = 1024UL * 1024UL;
    std::vector<char> chunk(ChunkSize);
    for (size_t written = 0; written < size; written += ChunkSize) {
        const size_t toWrite = std::min(ChunkSize, size - written);
        for (size_t j = 0; j < toWrite; ++j) {
            chunk[j] = static_cast<char>((written + j + static_cast<size_t>(seed)) % 256);
        }
        file.write(chunk.data(), static_cast<std::streamsize>(toWrite));
    }
}

void CreateTestTree()
{
    std::filesystem::remove_all(TestTreeRoot);
    std::filesystem::create_directories(TestTreeRoot);
    CreateTestFileAt(std::filesystem::path(TestTreeRoot) / "subdir_a" / "file_a.bin", FileASize, 0);
    CreateTestFileAt(std::filesystem::path(TestTreeRoot) / "subdir_b" / "file_b.bin", FileBSize, 42);
    CreateTestFileAt(std::filesystem::path(TestTreeRoot) / "file_root.bin", FileRootSize, 99);
}

// ── mount / directory helpers ─────────────────────────────────────────────────

// Runs fusermount3 -u in a child process so unmounting works from a thread/process
// that did not mount the filesystem. Uses posix_spawn (not fork) — under TSAN
// a fork() from a non-main thread deadlocks against ScopedErrorReportLock if a
// data-race report is in flight on another thread. posix_spawn goes through
// clone3+CLONE_VFORK and skips the at-fork handlers entirely.
//
// The process environment must NOT be read here: libfuse (>= 3.17) calls
// setenv("_FUSE_COMMFD", ...) on the mounting thread, so passing ::environ
// (or using posix_spawnp, which reads PATH via getenv) from another thread
// races with that setenv — TSan reports it from the deadline/LazyUnmountAt
// path. Instead, fusermount3's absolute path and a minimal envp are
// resolved once during static initialisation, before any thread exists.
struct FusermountSpawnInfo {
    std::string path;
    std::string pathEnv;
} __attribute__((aligned(64)));

FusermountSpawnInfo ResolveFusermount()
{
    FusermountSpawnInfo info;
    const char* pathVar = std::getenv("PATH"); // NOLINT(concurrency-mt-unsafe) — runs during static init, single-threaded
    const std::string searchPath = pathVar != nullptr ? pathVar : "/usr/local/bin:/usr/bin:/bin";
    info.pathEnv = "PATH=" + searchPath;
    info.path = "fusermount3";
    std::size_t begin = 0;
    while (begin <= searchPath.size()) {
        const std::size_t end = std::min(searchPath.find(':', begin), searchPath.size());
        const std::filesystem::path candidate = std::filesystem::path(searchPath.substr(begin, end - begin)) / "fusermount3";
        if (access(candidate.c_str(), X_OK) == 0) {
            info.path = candidate.string();
            break;
        }
        begin = end + 1;
    }
    return info;
}

const FusermountSpawnInfo& Fusermount()
{
    static const FusermountSpawnInfo Info = ResolveFusermount();
    return Info;
}

// Force resolution during static initialisation (single-threaded), so the
// first Fusermount() call from a test thread never touches the environment.
// NOLINTNEXTLINE(bugprone-throwing-static-initialization,cert-err58-cpp) — only std::bad_alloc; failing at startup is fine for a test binary.
[[maybe_unused]] const FusermountSpawnInfo& FusermountAtStartup = Fusermount();

void RunFusermount(const char* mountPoint, const char* flag)
{
    const auto& fusermount = Fusermount();
    std::string prog = fusermount.path;
    std::string arg1 = flag;
    std::string arg2 = mountPoint;
    std::array<char*, 4> args = { prog.data(), arg1.data(), arg2.data(), nullptr };
    std::string pathEnv = fusermount.pathEnv;
    std::array<char*, 2> envp = { pathEnv.data(), nullptr };

    pid_t pid = 0;
    const int spawnResult = posix_spawn(&pid, args[0], nullptr, nullptr, args.data(), envp.data());
    if (spawnResult != 0) {
        return;
    }
    waitpid(pid, nullptr, 0);
}

void UnmountAt(const char* mountPoint)
{
    RunFusermount(mountPoint, "-u");
}

void LazyUnmountAt(const char* mountPoint)
{
    RunFusermount(mountPoint, "-uz");
}

// `fusermount3 -uz` only detaches the mount point (`umount2(MNT_DETACH)`); it
// returns ENODEV to *new* syscalls but leaves any thread already blocked inside
// an in-flight FUSE request waiting forever for a reply that no longer comes
// (the daemon side has been torn down). Writing 1 to a connection's `abort`
// file fails all queued and in-flight requests with ECONNABORTED, unblocking
// any process stuck in pread/write/etc. Used in test stuck-recovery paths.
void AbortAllFuseConnections()
{
    DIR* dir = opendir("/sys/fs/fuse/connections");
    if (dir == nullptr) {
        return;
    }
    while (struct dirent* entry = readdir(dir)) { // NOLINT(concurrency-mt-unsafe)
        // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-array-to-pointer-decay,hicpp-no-array-decay)
        const std::string_view name(entry->d_name);
        if (name == "." || name == "..") {
            continue;
        }
        const std::string abortPath = "/sys/fs/fuse/connections/" + std::string(name) + "/abort";
        const int abortFd = open(abortPath.c_str(), O_WRONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
        if (abortFd < 0) {
            continue;
        }
        const char one = '1';
        // Ignore write errors: the connection may have already been torn down by
        // another path in the same teardown.
        [[maybe_unused]] const ssize_t written = write(abortFd, &one, 1);
        close(abortFd);
    }
    closedir(dir);
}

// Polls tryJoin() with progress logs every `logEvery` while waiting. After
// `hardDeadline` elapses, falls back to a blocking join() (still logged) so the
// caller never silently hangs without diagnostics. Returns the child's success.
bool JoinWithProgress(jprocess& proc, const char* name)
{
    constexpr auto LogEvery = std::chrono::seconds(2);
    constexpr auto HardDeadline = std::chrono::seconds(20);
    const auto start = std::chrono::steady_clock::now();
    auto nextLog = start + LogEvery;
    while (true) {
        const std::optional<bool> result = proc.tryJoin();
        if (result.has_value()) {
            const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start);
            std::cerr << "[shutdown] " << name << " exited (pid=" << proc.pid()
                      << " ok=" << *result << " after " << elapsed.count() << "ms)\n";
            return *result;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= nextLog) {
            const auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - start);
            std::cerr << "[shutdown] still waiting for " << name << " (pid=" << proc.pid()
                      << " elapsed=" << elapsed.count() << "s)\n";
            nextLog = now + LogEvery;
        }
        if (now - start >= HardDeadline) {
            std::cerr << "[shutdown] " << name << " (pid=" << proc.pid()
                      << ") exceeded soft deadline — falling back to blocking join()\n";
            const bool joinedOk = proc.join();
            const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start);
            std::cerr << "[shutdown] " << name << " blocking join() returned ok=" << joinedOk
                      << " (total " << elapsed.count() << "ms)\n";
            return joinedOk;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

void PrepareTestDirectories(const char* mountPoint, const char* cacheDir)
{
    UnmountAt(mountPoint); // clean up any leftover mount from a previous run
    std::filesystem::create_directories(mountPoint);
    std::filesystem::remove_all(cacheDir);
    std::filesystem::create_directories(cacheDir);
}

// ── file comparison ───────────────────────────────────────────────────────────

bool CompareFiles(const std::string& path1, const std::string& path2, size_t totalSize)
{
    constexpr size_t ChunkSize = 1024UL * 1024UL;
    std::ifstream file1(path1, std::ios::binary);
    std::ifstream file2(path2, std::ios::binary);
    if (!file1 || !file2) {
        return false;
    }
    std::vector<char> buf1(ChunkSize);
    std::vector<char> buf2(ChunkSize);
    size_t totalRead = 0;
    while (totalRead < totalSize) {
        const size_t remaining = totalSize - totalRead;
        const auto toRead = static_cast<std::streamsize>(std::min(ChunkSize, remaining));
        if (!file1.read(buf1.data(), toRead) || file1.gcount() != toRead) {
            return false;
        }
        if (!file2.read(buf2.data(), toRead) || file2.gcount() != toRead) {
            return false;
        }
        if (std::memcmp(buf1.data(), buf2.data(), static_cast<size_t>(toRead)) != 0) {
            return false;
        }
        totalRead += static_cast<size_t>(toRead);
    }
    return totalRead == totalSize;
}

bool CompareFiles(const std::string& path1, const std::string& path2, size_t totalSize, jprocess::stop_token stop)
{
    constexpr size_t ChunkSize = 1024UL * 1024UL;
    std::ifstream file1(path1, std::ios::binary);
    std::ifstream file2(path2, std::ios::binary);
    if (!file1 || !file2) {
        return false;
    }
    std::vector<char> buf1(ChunkSize);
    std::vector<char> buf2(ChunkSize);
    size_t totalRead = 0;
    while (totalRead < totalSize && !stop.stop_requested()) {
        const size_t remaining = totalSize - totalRead;
        const auto toRead = static_cast<std::streamsize>(std::min(ChunkSize, remaining));
        if (!file1.read(buf1.data(), toRead) || file1.gcount() != toRead || stop.stop_requested()) {
            return false;
        }
        if (!file2.read(buf2.data(), toRead) || file2.gcount() != toRead || stop.stop_requested()) {
            return false;
        }
        if (std::memcmp(buf1.data(), buf2.data(), static_cast<size_t>(toRead)) != 0) {
            return false;
        }
        totalRead += static_cast<size_t>(toRead);
    }
    return totalRead == totalSize;
}

bool CopyFileViaMount(const std::string& src, const std::string& dst, const char* label)
{
    std::error_code error;
    std::filesystem::copy_file(src, dst, std::filesystem::copy_options::overwrite_existing, error);
    if (error) {
        std::cerr << "[test] " << label << " failed: " << error.message() << "\n";
        return false;
    }
    std::cerr << "[test] " << label << " succeeded, size=" << std::filesystem::file_size(dst) << "\n";
    return true;
}

bool RandomReadComparison(const std::string& original, const std::string& mounted, size_t fileSize)
{
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,hicpp-vararg,android-cloexec-open)
    const int origFd = open(original.c_str(), O_RDONLY | O_CLOEXEC);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg,hicpp-vararg,android-cloexec-open)
    const int mntFd = open(mounted.c_str(), O_RDONLY | O_CLOEXEC);
    if (origFd < 0 || mntFd < 0) {
        if (origFd >= 0) {
            close(origFd);
        }
        if (mntFd >= 0) {
            close(mntFd);
        }
        return false;
    }

    // Max read size: 3 blocks, so reads regularly cross block boundaries
    constexpr size_t MaxReadSize = 3 * FuseBlockSize;
    std::vector<char> origBuf(MaxReadSize);
    std::vector<char> mntBuf(MaxReadSize);

    std::mt19937_64 rng(std::random_device {}()); // NOLINT(cert-msc51-cpp)
    std::uniform_int_distribution<size_t> offsetDist(0, fileSize - 1);

    constexpr size_t NumReads = 50;
    for (size_t i = 0; i < NumReads; ++i) {
        const size_t offset = offsetDist(rng);
        const size_t maxSize = std::min(MaxReadSize, fileSize - offset);
        std::uniform_int_distribution<size_t> sizeDist(1, maxSize);
        const size_t size = sizeDist(rng);

        const ssize_t origRead = pread(origFd, origBuf.data(), size, static_cast<off_t>(offset));
        const ssize_t mntRead = pread(mntFd, mntBuf.data(), size, static_cast<off_t>(offset));

        if (std::cmp_not_equal(origRead, size) || std::cmp_not_equal(mntRead, size)) {
            std::cerr << "[test] pread failed at offset=" << offset << " size=" << size
                      << " origRead=" << origRead << " mntRead=" << mntRead << "\n";
            close(origFd);
            close(mntFd);
            return false;
        }
        if (std::memcmp(origBuf.data(), mntBuf.data(), size) != 0) {
            std::cerr << "[test] mismatch at offset=" << offset << " size=" << size << "\n";
            close(origFd);
            close(mntFd);
            return false;
        }
    }

    close(origFd);
    close(mntFd);
    return true;
}

// ── server helper ─────────────────────────────────────────────────────────────

void RunServer(std::stop_token stop, uint16_t port, const char* root, const char* cacheDir)
{
    FastTransportContext src(ConnectionAddr("127.0.0.1", port));
    const IConnection::Ptr srcConnection = src.Accept(stop);
    if (srcConnection == nullptr) {
        return;
    }
    srcConnection->AddFreeRecvPackets(UDPQueue::CreateBuffers(FastTransport::Test::RecvBufferCount));
    srcConnection->AddFreeSendPackets(UDPQueue::CreateBuffers(FastTransport::Test::SendBufferCount));
    FileTree fileTree(root, cacheDir);
    ServerTaskScheduler scheduler(*srcConnection, fileTree);
    scheduler.Schedule(ServerMessageTypeReadJob::Create(fileTree, IPacket::List()));
    scheduler.Wait(stop);
}

void RunServerWithInotify(std::stop_token stop, uint16_t port, const char* root, const char* cacheDir)
{
    FastTransportContext src(ConnectionAddr("127.0.0.1", port));
    const IConnection::Ptr srcConnection = src.Accept(stop);
    if (srcConnection == nullptr) {
        return;
    }
    srcConnection->AddFreeRecvPackets(UDPQueue::CreateBuffers(FastTransport::Test::RecvBufferCount));
    srcConnection->AddFreeSendPackets(UDPQueue::CreateBuffers(FastTransport::Test::SendBufferCount));
    FileTree fileTree(root, cacheDir);
    ServerTaskScheduler scheduler(*srcConnection, fileTree);
    // First: it gives the tree the watcher the requests need.
    scheduler.Schedule(std::make_unique<FastTransport::TaskQueue::InotifyWatcherJob>(root, fileTree, scheduler));
    scheduler.Schedule(ServerMessageTypeReadJob::Create(fileTree, IPacket::List()));
    scheduler.Wait(stop);
}

size_t CountDirEntries(const std::string& path)
{
    size_t count = 0;
    DIR* dir = opendir(path.c_str());
    if (dir == nullptr) {
        return 0;
    }
    while (struct dirent* entry = readdir(dir)) { // NOLINT(concurrency-mt-unsafe)
        // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-array-to-pointer-decay,hicpp-no-array-decay)
        const std::string_view name(entry->d_name);
        if (name != "." && name != "..") {
            ++count;
        }
    }
    closedir(dir);
    return count;
}

// ── directory listing helper ──────────────────────────────────────────────────

bool ListDirectoriesIterative(const std::string& root)
{
    std::vector<std::string> stack = { root };
    while (!stack.empty()) {
        const std::string path = std::move(stack.back());
        stack.pop_back();

        DIR* dir = opendir(path.c_str());
        if (dir == nullptr) {
            std::cerr << "[test] opendir failed: " << path << "\n";
            return false;
        }
        while (struct dirent* entry = readdir(dir)) { // NOLINT(concurrency-mt-unsafe)
            // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-array-to-pointer-decay,hicpp-no-array-decay)
            const std::string_view name(entry->d_name);
            if (name == "." || name == "..") {
                continue;
            }
            std::string fullPath = path;
            fullPath += '/';
            fullPath += name;
            std::cerr << "[test] listed: " << fullPath << "\n";
            if (entry->d_type == DT_DIR) {
                stack.push_back(std::move(fullPath));
            }
        }
        closedir(dir);
    }
    return true;
}

// Loop helpers: intended to run inside a jprocess child.

bool ListDirectoriesLoop(const std::string& root, jprocess::stop_token stop)
{
    constexpr int NumIterations = 10;
    for (int iteration = 0; iteration < NumIterations; ++iteration) {
        if (stop.stop_requested()) {
            std::cerr << "[test] listProcess stopped at iteration " << iteration << "\n";
            return false;
        }
        if (!ListDirectoriesIterative(root)) {
            std::cerr << "[test] listProcess failed at iteration " << iteration << "\n";
            return false;
        }
    }
    std::cerr << "[test] listProcess completed " << NumIterations << " iterations\n";
    return true;
}

bool ReadFileComparisonLoop(const std::string& orig, const std::string& mnt,
    size_t size, const char* name, jprocess::stop_token stop)
{
    constexpr int NumIterations = 5;
    for (int iteration = 0; iteration < NumIterations; ++iteration) {
        if (stop.stop_requested()) {
            std::cerr << "[test] " << name << " stopped at iteration " << iteration << "\n";
            return false;
        }
        if (!CompareFiles(orig, mnt, size, stop)) {
            std::cerr << "[test] " << name << " comparison failed at iteration " << iteration << "\n";
            return false;
        }
    }
    std::cerr << "[test] " << name << " completed " << NumIterations << " iterations\n";
    return true;
}

} // namespace

TEST(RemoteFileSystemTest, ReadFileOverNetwork) // NOLINT(readability-function-cognitive-complexity)
{
    PrepareTestDirectories(MountPoint, CacheDir);
    CreateTestFile();

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServer(stop, ServerPort, "/tmp", CacheDir);
    });

    std::this_thread::sleep_for(10ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        FastTransportContext dst(ConnectionAddr("127.0.0.1", ClientPort));
        const IConnection::Ptr dstConnection = dst.Connect(ConnectionAddr("127.0.0.1", ServerPort));
        dstConnection->AddFreeRecvPackets(UDPQueue::CreateBuffers(FastTransport::Test::RecvBufferCount));
        dstConnection->AddFreeSendPackets(UDPQueue::CreateBuffers(FastTransport::Test::SendBufferCount));

        FileTree fileTree("/tmp/rfs_client_tree", CacheDir);
        // filesystem must outlive scheduler (scheduler's workers call fuse_reply_*).
        auto filesystem = std::make_unique<RemoteFileSystem>(MountPoint);
        auto scheduler = std::make_unique<ClientTaskScheduler>(*dstConnection, fileTree);
        scheduler->Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));
        RemoteFileSystem::scheduler = scheduler.get();
        filesystem->Start(stop);

        const std::string mntFile = std::string(MountPoint) + "/" + TestFileName;
        jprocess proc([&mntFile](jprocess::stop_token /*stop*/) -> bool {
            if (!CompareFiles(TestFilePath, mntFile, TestFileSize)) {
                std::cerr << "[test] first comparison failed\n";
                return false;
            }
            if (!CopyFileViaMount(mntFile, CopyFilePath, "copy_file")) {
                return false;
            }
            if (!CompareFiles(TestFilePath, CopyFilePath, TestFileSize)) {
                std::cerr << "[test] copy comparison failed\n";
                return false;
            }
            if (!CopyFileViaMount(mntFile, Copy2FilePath, "copy2_file")) {
                return false;
            }
            return CompareFiles(TestFilePath, Copy2FilePath, TestFileSize);
        });
        testResult = proc.join();

        stopSource.request_stop();
        UnmountAt(MountPoint);

        scheduler->Wait(stop);
        scheduler.reset();
        filesystem.reset();
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(300s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }

    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
        UnmountAt(MountPoint);
    }

    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "File read via FUSE did not match original ("
                            << TestFileSize << " bytes expected)";
}

TEST(RemoteFileSystemTest, ReadFileRandomAccess) // NOLINT(readability-function-cognitive-complexity)
{
    PrepareTestDirectories(MountPoint2, CacheDir2);
    if (!std::filesystem::exists(TestFilePath)) {
        CreateTestFile();
    }

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServer(stop, ServerPort2, "/tmp", CacheDir2);
    });

    std::this_thread::sleep_for(500ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        FastTransportContext dst(ConnectionAddr("127.0.0.1", ClientPort2));
        const IConnection::Ptr dstConnection = dst.Connect(ConnectionAddr("127.0.0.1", ServerPort2));
        dstConnection->AddFreeRecvPackets(UDPQueue::CreateBuffers(FastTransport::Test::RecvBufferCount));
        dstConnection->AddFreeSendPackets(UDPQueue::CreateBuffers(FastTransport::Test::SendBufferCount));

        FileTree fileTree("/tmp/rfs_client_tree2", CacheDir2);
        auto filesystem = std::make_unique<RemoteFileSystem>(MountPoint2);
        auto scheduler = std::make_unique<ClientTaskScheduler>(*dstConnection, fileTree);
        scheduler->Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));
        RemoteFileSystem::scheduler = scheduler.get();
        filesystem->Start(stop);

        const std::string mntFile = std::string(MountPoint2) + "/" + TestFileName;
        jprocess proc([&mntFile](jprocess::stop_token /*stop*/) -> bool {
            const bool result = RandomReadComparison(TestFilePath, mntFile, TestFileSize);
            if (!result) {
                std::cerr << "[test] random read comparison failed\n";
            }
            return result;
        });
        testResult = proc.join();

        stopSource.request_stop();
        UnmountAt(MountPoint2);

        scheduler->Wait(stop);
        scheduler.reset();
        filesystem.reset();
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(300s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }

    if (!stopSource.stop_requested()) {
        stopSource.request_stop();
    }

    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();

    EXPECT_TRUE(testResult) << "Random read via FUSE did not match original";
}

TEST(RemoteFileSystemTest, ParallelListAndReadFiles) // NOLINT(readability-function-cognitive-complexity)
{
    PrepareTestDirectories(MountPoint3, CacheDir3);
    CreateTestTree();

    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServer(stop, ServerPort3, TestTreeRoot, CacheDir3);
    });

    std::this_thread::sleep_for(10ms);

    std::jthread clientThread([&testResult, &stopSource](std::stop_token stop) {
        FastTransportContext dst(ConnectionAddr("127.0.0.1", ClientPort3));
        const IConnection::Ptr dstConnection = dst.Connect(ConnectionAddr("127.0.0.1", ServerPort3));
        dstConnection->AddFreeRecvPackets(UDPQueue::CreateBuffers(FastTransport::Test::RecvBufferCount));
        dstConnection->AddFreeSendPackets(UDPQueue::CreateBuffers(FastTransport::Test::SendBufferCount));

        FileTree fileTree("/tmp/rfs_client_tree3", CacheDir3);
        auto filesystem = std::make_unique<RemoteFileSystem>(MountPoint3);
        auto scheduler = std::make_unique<ClientTaskScheduler>(*dstConnection, fileTree);
        scheduler->Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));
        RemoteFileSystem::scheduler = scheduler.get();
        filesystem->Start(stop);

        const std::string mntRoot = MountPoint3;
        const std::string origA = std::string(TestTreeRoot) + "/subdir_a/file_a.bin";
        const std::string mntA = mntRoot + "/subdir_a/file_a.bin";
        const std::string origB = std::string(TestTreeRoot) + "/subdir_b/file_b.bin";
        const std::string mntB = mntRoot + "/subdir_b/file_b.bin";
        const std::string origRootFile = std::string(TestTreeRoot) + "/file_root.bin";
        const std::string mntRootFile = mntRoot + "/file_root.bin";

        // Each operation runs in its own child process so all proceed in parallel.
        jprocess procList([&mntRoot](jprocess::stop_token stop) -> bool {
            return ListDirectoriesLoop(mntRoot, stop);
        });
        jprocess procFileA([&origA, &mntA](jprocess::stop_token stop) -> bool {
            return ReadFileComparisonLoop(origA, mntA, FileASize, "file_a.bin", stop);
        });
        jprocess procFileB([&origB, &mntB](jprocess::stop_token stop) -> bool {
            return ReadFileComparisonLoop(origB, mntB, FileBSize, "file_b.bin", stop);
        });
        jprocess procRoot([&origRootFile, &mntRootFile](jprocess::stop_token stop) -> bool {
            return ReadFileComparisonLoop(origRootFile, mntRootFile, FileRootSize, "file_root.bin", stop);
        });

        std::cerr << "[shutdown] child pids: procList=" << procList.pid()
                  << " procFileA=" << procFileA.pid()
                  << " procFileB=" << procFileB.pid()
                  << " procRoot=" << procRoot.pid() << "\n";

        // All processes run a fixed number of iterations and exit on their own.
        // Wait for all four to complete (with a safety timeout).
        static constexpr auto TestTimeout = std::chrono::seconds(300);
        std::optional<bool> listResult;
        std::optional<bool> fileAResult;
        std::optional<bool> fileBResult;
        std::optional<bool> fileRootResult;
        const auto testDeadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(TestTimeout);
        while (std::chrono::steady_clock::now() < testDeadline) {
            if (!listResult) {
                listResult = procList.tryJoin();
            }
            if (!fileAResult) {
                fileAResult = procFileA.tryJoin();
            }
            if (!fileBResult) {
                fileBResult = procFileB.tryJoin();
            }
            if (!fileRootResult) {
                fileRootResult = procRoot.tryJoin();
            }
            if (listResult && fileAResult && fileBResult && fileRootResult) {
                break;
            }
            std::this_thread::sleep_for(50ms);
        }

        const bool anyStuck = !listResult || !fileAResult || !fileBResult || !fileRootResult;
        if (anyStuck) {
            // A process is stuck in a FUSE syscall (e.g. read waiting for a block that
            // never arrives). The stop flag cannot unblock a process waiting inside the
            // kernel. Close the FUSE session fd to send ENODEV to all blocked syscalls.
            //
            // Order matters: stop FUSE callbacks first so they don't race with scheduler
            // teardown, then drain the scheduler, cancel pending requests, destroy the fd.
            std::cerr << "[shutdown] stuck:"
                      << (!listResult ? " procList" : "")
                      << (!fileAResult ? " procFileA" : "")
                      << (!fileBResult ? " procFileB" : "")
                      << (!fileRootResult ? " procRoot" : "")
                      << " — forcing shutdown\n";
            // Signal stuck processes to exit via stop token before we tear down FUSE.
            std::cerr << "[shutdown] step: request_stop on all children\n";
            procList.request_stop();
            procFileA.request_stop();
            procFileB.request_stop();
            procRoot.request_stop();
            // Stuck syscalls inside the children are blocked in the kernel
            // waiting for a FUSE reply. Stopping the session / scheduler can't
            // wake them — we need to abort the FUSE connection so the kernel
            // fails them with ECONNABORTED. Do this BEFORE tearing down the
            // session so the children unblock while waitpid is still pending.
            std::cerr << "[shutdown] step: AbortAllFuseConnections() begin\n";
            AbortAllFuseConnections();
            std::cerr << "[shutdown] step: AbortAllFuseConnections() done\n";
            std::cerr << "[shutdown] step: filesystem->RequestStopAndWait() begin\n";
            filesystem->RequestStopAndWait();
            std::cerr << "[shutdown] step: filesystem->RequestStopAndWait() done\n";
            std::cerr << "[shutdown] step: scheduler.reset() begin\n";
            scheduler.reset();
            std::cerr << "[shutdown] step: scheduler.reset() done\n";
            std::cerr << "[shutdown] step: fileTree.CancelAllPendingJobs() begin\n";
            fileTree.CancelAllPendingJobs();
            std::cerr << "[shutdown] step: fileTree.CancelAllPendingJobs() done\n";
            std::cerr << "[shutdown] step: filesystem.reset() begin\n";
            filesystem.reset();
            std::cerr << "[shutdown] step: filesystem.reset() done\n";
            // A request nobody replied to may still hold one.
            jprocess::closeFuseDescriptors();
        }

        std::cerr << "[shutdown] joining procList (pid=" << procList.pid() << ")\n";
        const bool listOk = listResult.value_or(JoinWithProgress(procList, "procList"));
        std::cerr << "[shutdown] procList joined: " << listOk << "\n";

        std::cerr << "[shutdown] joining procFileA (pid=" << procFileA.pid() << ")\n";
        const bool fileAOk = fileAResult.value_or(JoinWithProgress(procFileA, "procFileA"));
        std::cerr << "[shutdown] procFileA joined: " << fileAOk << "\n";

        std::cerr << "[shutdown] joining procFileB (pid=" << procFileB.pid() << ")\n";
        const bool fileBOk = fileBResult.value_or(JoinWithProgress(procFileB, "procFileB"));
        std::cerr << "[shutdown] procFileB joined: " << fileBOk << "\n";

        std::cerr << "[shutdown] joining procRoot (pid=" << procRoot.pid() << ")\n";
        const bool fileRootOk = fileRootResult.value_or(JoinWithProgress(procRoot, "procRoot"));
        std::cerr << "[shutdown] procRoot joined: " << fileRootOk << "\n";

        testResult = listOk && fileAOk && fileBOk && fileRootOk;
        std::cerr << "[shutdown] testResult=" << testResult
                  << " (list=" << listOk << " fileA=" << fileAOk
                  << " fileB=" << fileBOk << " fileRoot=" << fileRootOk << ")\n";

        stopSource.request_stop();

        if (!anyStuck) {
            std::cerr << "[shutdown] happy-path: UnmountAt() begin\n";
            UnmountAt(MountPoint3);
            std::cerr << "[shutdown] happy-path: UnmountAt() done; scheduler->Wait() begin\n";
            scheduler->Wait(stop);
            std::cerr << "[shutdown] happy-path: scheduler->Wait() done; scheduler.reset()\n";
            scheduler.reset();
            std::cerr << "[shutdown] happy-path: scheduler.reset() done; filesystem.reset()\n";
            filesystem.reset();
            std::cerr << "[shutdown] happy-path: filesystem.reset() done\n";
        }
    });

    // Longer than TestTimeout: this one ends the session under the children.
    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(360s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
    }

    if (!stopSource.stop_requested()) {
        // Safety fallback: the client thread is stuck (should not happen normally).
        std::cerr << "[shutdown] OUTER deadline exceeded — clientThread is still running\n";
        stopSource.request_stop();
        std::cerr << "[shutdown] OUTER: LazyUnmountAt() begin\n";
        LazyUnmountAt(MountPoint3);
        std::cerr << "[shutdown] OUTER: LazyUnmountAt() done\n";
        // Lazy unmount only detaches; in-flight FUSE syscalls in stuck child
        // processes need an explicit abort to fail and let waitpid return.
        std::cerr << "[shutdown] OUTER: AbortAllFuseConnections() begin\n";
        AbortAllFuseConnections();
        std::cerr << "[shutdown] OUTER: AbortAllFuseConnections() done\n";
    } else {
        std::cerr << "[shutdown] OUTER: clientThread signalled completion within deadline\n";
    }

    std::cerr << "[shutdown] OUTER: requesting clientThread stop\n";
    clientThread.request_stop();
    std::cerr << "[shutdown] OUTER: joining clientThread\n";
    {
        const auto joinStart = std::chrono::steady_clock::now();
        clientThread.join();
        const auto total = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - joinStart);
        std::cerr << "[shutdown] OUTER: clientThread joined (after " << total.count() << "ms)\n";
    }

    std::cerr << "[shutdown] OUTER: requesting serverThread stop\n";
    serverThread.request_stop();
    std::cerr << "[shutdown] OUTER: joining serverThread\n";
    {
        const auto joinStart = std::chrono::steady_clock::now();
        serverThread.join();
        const auto total = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - joinStart);
        std::cerr << "[shutdown] OUTER: serverThread joined (after " << total.count() << "ms)\n";
    }

    EXPECT_TRUE(testResult) << "Parallel list/read test had failures";
}

namespace {

// Helper: sets up client (connect, FUSE start, session), runs body(stop), then tears down.
// body should signal stopSource when done.
template <typename Body>
void RunClientWithNotify(std::stop_token stop, uint16_t port, const char* mountPoint, const char* cacheDir,
    const char* serverRoot, std::stop_source& stopSource, std::atomic<bool>& result, Body&& body)
{
    FastTransportContext dst(ConnectionAddr("127.0.0.1", port));
    const IConnection::Ptr dstConnection = dst.Connect(ConnectionAddr("127.0.0.1", static_cast<uint16_t>(port - 100)));
    dstConnection->AddFreeRecvPackets(UDPQueue::CreateBuffers(FastTransport::Test::RecvBufferCount));
    dstConnection->AddFreeSendPackets(UDPQueue::CreateBuffers(FastTransport::Test::SendBufferCount));

    FileTree fileTree(serverRoot, cacheDir);
    auto filesystem = std::make_unique<RemoteFileSystem>(mountPoint);
    auto scheduler = std::make_unique<ClientTaskScheduler>(*dstConnection, fileTree);
    scheduler->Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));
    RemoteFileSystem::scheduler = scheduler.get();
    filesystem->Init();
    RemoteFileSystem::notifier = filesystem->GetNotifier();
    filesystem->Start(stop);

    result = std::forward<Body>(body)(stop, fileTree, mountPoint);

    RemoteFileSystem::notifier = nullptr;
    stopSource.request_stop();
    UnmountAt(mountPoint);
    scheduler->Wait(stop);
    scheduler.reset();
    filesystem.reset();
}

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
namespace {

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

// Regression test for the RemoteFileHandle UAF (see RemoteFileHandleRegistry.hpp):
// the server schedules Reads on a disk queue while Releases run on the main
// queue, so a Release that lands between a Read's main-queue allocation phase
// and its disk-queue execution phase used to free the handle the disk thread
// was about to dereference. Many concurrent open/pread/close cycles on the
// same file maximise overlap between in-flight Reads and Releases for the
// SAME RemoteFileHandle. Under TSan/ASan this exercises the registry's
// Acquire/Take handoff; any regression that drops a handle while a Read is
// mid-flight surfaces as a UAF or a data race.
namespace {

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

// Opening an existing file for writing and writing through it must change the
// server file. Before the remote write path, such a write went to the local
// passthrough FuseWriteBuf, which treats fileInfo->fh as an fd although for the
// remote mount it holds a FileHandle*. Read-only opens keep working.
namespace {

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

bool Check(bool condition, const char* what)
{
    if (!condition) {
        std::cerr << "[test] " << what << " failed: " << std::strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
    }
    return condition;
}

bool ListsName(const std::string& directory, const std::string& name)
{
    std::error_code error;
    return std::ranges::any_of(std::filesystem::directory_iterator(directory, error), [&name](const auto& entry) { return entry.path().filename() == name; });
}

// fsync through any handle waits for the writes of all, and for every change
// before it: the server does them in order.
bool SyncFile(const std::filesystem::path& path)
{
    const int file = open(path.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    const bool synced = file >= 0 && fsync(file) == 0;
    if (file >= 0) {
        close(file);
    }
    return synced;
}

// Changes the client sends without waiting (unlink) reach the server soon
// after the call returns.
bool WaitOnServer(const std::filesystem::path& path, bool expected)
{
    for (int attempt = 0; attempt < 100; ++attempt) { // NOLINT(readability-magic-numbers)
        if (std::filesystem::exists(path) == expected) {
            return true;
        }
        std::this_thread::sleep_for(20ms);
    }
    return false;
}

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

// Writes through the mount: create, overwrite, a write larger than one FUSE
// request, O_APPEND, truncate. Each change must reach the server file, and a
// read through the mount after it must see the new data even if the old data
// was cached on the client, with the server's mtime and ctime.
namespace {
constexpr uint16_t ServerPort11 = 33100;
constexpr uint16_t ClientPort11 = 33200;
constexpr const char* MountPoint11 = "/tmp/mnt_write_ops";
constexpr const char* CacheDir11 = "/tmp/write_ops_cache";
constexpr const char* ServerRoot11 = "/tmp/write_ops_server";

std::string ReadWhole(const std::filesystem::path& path)
{
    std::ifstream stream(path, std::ios::binary);
    return { std::istreambuf_iterator<char>(stream), std::istreambuf_iterator<char>() };
}

// Compares file contents; on a mismatch tells the sizes and the first
// differing offset.
bool SameContent(const std::string& actual, const std::string& expected, const char* what)
{
    if (actual == expected) {
        return true;
    }
    const auto [actualEnd, expectedEnd] = std::ranges::mismatch(actual, expected);
    std::cerr << "[test] " << what << " failed: size " << actual.size() << ", expected " << expected.size()
              << ", first difference at " << (actualEnd - actual.begin()) << "\n";
    return false;
}

bool WriteAll(int file, const std::string& data, off_t offset)
{
    return pwrite(file, data.data(), data.size(), offset) == static_cast<ssize_t>(data.size());
}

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

// rename through the mount: to another directory, over an existing file,
// RENAME_NOREPLACE and RENAME_EXCHANGE. The server directory must change the
// same way, and the mount must read the data under the new names, even data
// it had cached under the old one.
namespace {
constexpr uint16_t ServerPort12 = 33300;
constexpr uint16_t ClientPort12 = 33400;
constexpr const char* MountPoint12 = "/tmp/mnt_rename_ops";
constexpr const char* CacheDir12 = "/tmp/rename_ops_cache";
constexpr const char* ServerRoot12 = "/tmp/rename_ops_server";

bool CreateWith(const std::filesystem::path& path, const std::string& data)
{
    constexpr mode_t FileMode = 0644;
    const int file = open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, FileMode); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    if (file < 0) {
        return false;
    }
    const bool written = WriteAll(file, data, 0);
    close(file);
    return written;
}

bool RenameOpsBody(const char* mountPoint) // NOLINT(readability-function-cognitive-complexity)
{
    const std::filesystem::path mount = mountPoint;
    const std::filesystem::path server = ServerRoot12;
    constexpr mode_t DirMode = 0755;

    bool result = Check(mkdir((mount / "a").c_str(), DirMode) == 0 && mkdir((mount / "b").c_str(), DirMode) == 0, "mkdir");
    result = result && Check(CreateWith(mount / "a" / "f", "first"), "create a/f");
    result = result && SameContent(ReadWhole(mount / "a" / "f"), "first", "read a/f (now cached)");

    result = result && Check(rename((mount / "a" / "f").c_str(), (mount / "b" / "g").c_str()) == 0, "rename a/f -> b/g");
    result = result && Check(SyncFile(mount), "fsync the root");
    result = result && Check(!std::filesystem::exists(server / "a" / "f"), "server a/f gone");
    result = result && SameContent(ReadWhole(server / "b" / "g"), "first", "server b/g");
    struct stat mountStat {};
    result = result && Check(stat((mount / "a" / "f").c_str(), &mountStat) != 0 && errno == ENOENT, "mount a/f gone");
    result = result && SameContent(ReadWhole(mount / "b" / "g"), "first", "mount reads b/g");
    result = result && Check(!ListsName(mount / "a", "f") && ListsName(mount / "b", "g"), "readdir sees the move");

    result = result && Check(CreateWith(mount / "b" / "h", "second"), "create b/h");
    result = result && Check(rename((mount / "b" / "g").c_str(), (mount / "b" / "h").c_str()) == 0, "rename over b/h");
    result = result && Check(SyncFile(mount), "fsync the root");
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

constexpr uint16_t ServerPort13 = 33500;
constexpr uint16_t ClientPort13 = 33600;
constexpr const char* MountPoint13 = "/tmp/mnt_name_cache";
constexpr const char* CacheDir13 = "/tmp/name_cache_cache";
constexpr const char* ServerRoot13 = "/tmp/name_cache_server";

// Waits until `exists(path)` matches `expected` through the mount.
template <class Condition>
bool WaitFor(const Condition& condition)
{
    for (int i = 0; i < 500 && !condition(); ++i) {
        std::this_thread::sleep_for(20ms);
    }
    return condition();
}

bool WaitForExists(const std::filesystem::path& path, bool expected)
{
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (std::chrono::steady_clock::now() < deadline) {
        struct stat stbuf {};
        if ((stat(path.c_str(), &stbuf) == 0) == expected) {
            return true;
        }
        std::this_thread::sleep_for(50ms);
    }
    return false;
}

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

// The client answers getattr from the attributes it keeps. They must follow
// the client's own changes (the kernel asks again after each of them) and,
// through the server's notifications, changes made on the server.
namespace {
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
    result = result && Check(SyncFile(mount), "fsync the root");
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
    std::filesystem::permissions(server / "h", static_cast<std::filesystem::perms>(NewMode), error);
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

// Truncating through the mount, down and then up: the reads see the kept
// head, zeros where the file was cut (the client answers them without the
// server) and what is written there afterwards; the server file agrees.
namespace {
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

// A directory this client made: it answers lookups of missing names and
// unlinks of files itself, and sends the unlinks without waiting. The server
// must still end up with the same entries, and a file created on the server
// behind the client's back must still appear.
namespace {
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
    result = result && SameContent(ReadWhole(mount / "d" / "z"), "remote", "mount reads d/z");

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

// The server watches a directory only when the client uses it. These were
// there before the client came.
namespace {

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
    result = result && Check(tree.GetCachedPackets() > 0, "the data is cached");
    tree.SetDataLifetime(1s);
    for (int i = 0; i < 100 && tree.GetCachedPackets() > 0; ++i) {
        std::this_thread::sleep_for(100ms);
    }
    result = result && Check(tree.GetCachedPackets() == 0, "unused data is dropped");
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
    tree.SetDataLifetime(1s);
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

// Writes the client confirms before the server has them. The server is behind
// a UdpProxy, which can hold back everything between the two.
namespace {

using FastTransport::Test::UdpProxy;

struct SlowServer {
    UdpProxy& link; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    FileTree& tree; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::filesystem::path mount;
    std::filesystem::path server;
} __attribute__((aligned(128)));

// Mounts a new server directory for `body` and expects it to return true.
void RunWithSlowServer(const std::string& name, uint16_t clientPort, const std::function<bool(SlowServer&)>& body)
{
    const std::string mountPoint = "/tmp/mnt_" + name;
    const std::string cacheDir = "/tmp/" + name + "_cache";
    const std::string serverRoot = "/tmp/" + name + "_server";
    std::filesystem::remove_all(serverRoot);
    std::filesystem::create_directories(serverRoot);
    PrepareTestDirectories(mountPoint.c_str(), cacheDir.c_str());

    const auto proxyPort = static_cast<uint16_t>(clientPort - 100);
    const auto serverPort = static_cast<uint16_t>(clientPort - 200);
    UdpProxy link(proxyPort, clientPort, serverPort);
    std::atomic<bool> testResult { false };
    std::stop_source stopSource;
    std::jthread serverThread([&](std::stop_token stop) {
        RunServerWithInotify(stop, serverPort, serverRoot.c_str(), cacheDir.c_str());
    });
    std::this_thread::sleep_for(50ms);
    std::jthread clientThread([&](std::stop_token stop) {
        RunClientWithNotify(stop, clientPort, mountPoint.c_str(), cacheDir.c_str(), serverRoot.c_str(), stopSource, testResult,
            [&](std::stop_token /*stop*/, FileTree& tree, const char* mount) {
                SlowServer setup { .link = link, .tree = tree, .mount = mount, .server = serverRoot };
                const bool result = body(setup);
                link.Release();
                return result;
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(60s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(50ms);
    }
    if (!stopSource.stop_requested()) {
        std::cerr << "[shutdown] " << name << " deadline exceeded\n";
        link.Release();
        stopSource.request_stop();
        LazyUnmountAt(mountPoint.c_str());
    }
    std::this_thread::sleep_for(200ms); // the release and forget replies
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();
    EXPECT_TRUE(testResult);
}

std::string Pattern(size_t size, unsigned seed)
{
    std::string text(size, '\0');
    for (size_t i = 0; i < size; ++i) {
        text[i] = static_cast<char>('a' + ((i + (i / 1000) + seed) % 26));
    }
    return text;
}

int OpenNew(const std::filesystem::path& path)
{
    constexpr mode_t FileMode = 0644;
    return open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC | O_CLOEXEC, FileMode); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
}

template <class Future>
bool Finishes(Future& future, std::chrono::milliseconds limit)
{
    return future.wait_for(limit) == std::future_status::ready;
}

} // namespace

TEST(DelayedWriteTest, WritesDoNotWaitForTheServer)
{
    RunWithSlowServer("delayed_write", 35300, [](SlowServer& setup) {
        const std::string text = Pattern(300UL * 1024, 0);
        const int file = OpenNew(setup.mount / "file");
        std::filesystem::create_directory(setup.mount / "d");
        const int gone = OpenNew(setup.mount / "d" / "gone");
        bool result = Check(file >= 0 && gone >= 0, "create");

        setup.link.Hold();
        auto writes = std::async(std::launch::async, [&] {
            bool written = true;
            for (size_t offset = 0; offset < text.size(); offset += 4096) {
                written = written && WriteAll(file, text.substr(offset, 4096), static_cast<off_t>(offset));
            }
            written = written && WriteAll(file, "over", 100) && WriteAll(gone, text, 0);
            // The server has not heard of the data when the file goes.
            close(gone);
            return written && unlink((setup.mount / "d" / "gone").c_str()) == 0;
        });
        result = Check(Finishes(writes, 10s), "the writes return while the server is out of reach") && result;
        result = Check(std::filesystem::file_size(setup.server / "file") == 0, "the server does not have them yet") && result;
        setup.link.Release();
        result = Check(writes.get(), "writes") && result;

        std::string expected = text;
        expected.replace(100, 4, "over");
        result = Check(fsync(file) == 0, "fsync") && result;
        result = result && SameContent(ReadWhole(setup.server / "file"), expected, "server");
        result = result && SameContent(ReadWhole(setup.mount / "file"), expected, "mount");
        result = result && Check(!std::filesystem::exists(setup.server / "d" / "gone"), "the unlinked file is gone on the server");
        close(file);
        return result;
    });
}

TEST(DelayedWriteTest, FsyncWaitsForTheServer)
{
    RunWithSlowServer("delayed_fsync", 35600, [](SlowServer& setup) {
        const std::string text = Pattern(100000, 1);
        const int file = OpenNew(setup.mount / "file");
        bool result = Check(file >= 0, "create");

        setup.link.Hold();
        auto write = std::async(std::launch::async, [&] { return WriteAll(file, text, 0); });
        result = Check(Finishes(write, 10s), "the write returns") && result;
        auto sync = std::async(std::launch::async, [&] { return fsync(file); });
        result = Check(!Finishes(sync, 300ms), "fsync waits") && result;
        setup.link.Release();
        result = Check(write.get() && sync.get() == 0, "write and fsync") && result;
        // At once: nothing else waited for the server.
        result = result && SameContent(ReadWhole(setup.server / "file"), text, "server after fsync");
        close(file);
        return result;
    });
}

// "echo text > file" on an existing file left the end of the longer old content,
// on the server too: nobody truncated the file for O_TRUNC.
TEST(DelayedWriteTest, OpenTruncatesAnExistingFile)
{
    RunWithSlowServer("open_truncate", 37100, [](SlowServer& setup) {
        const std::string old = Pattern(10000, 4);
        bool result = Check(CreateWith(setup.server / "remote", old), "create on the server");
        result = Check(CreateWith(setup.mount / "own", old) && CreateWith(setup.mount / "read", old), "create") && result;
        // In the caches of the kernel and the client.
        result = result && SameContent(ReadWhole(setup.mount / "read"), old, "before");

        for (const auto& [name, data] : { std::pair<const char*, std::string> { "own", "new" }, { "read", "" }, { "remote", "new" } }) {
            result = Check(CreateWith(setup.mount / name, data), name) && result;
            result = SameContent(ReadWhole(setup.mount / name), data, name) && result;
            result = Check(SyncFile(setup.mount / name), "fsync") && result;
            result = SameContent(ReadWhole(setup.server / name), data, "server") && result;
        }
        return result;
    });
}

// The confirmed bytes are bounded: past the limit the writer waits.
TEST(DelayedWriteTest, WriterWaitsAtTheLimit)
{
    RunWithSlowServer("delayed_limit", 36500, [](SlowServer& setup) {
        constexpr size_t Part = 16UL * 1024;
        setup.tree.GetUnsyncedChanges().SetLimit(4 * Part);
        const std::string text = Pattern(10 * Part, 2);
        const int file = OpenNew(setup.mount / "file");
        bool result = Check(file >= 0, "create");

        setup.link.Hold();
        std::atomic<size_t> written { 0 };
        auto writes = std::async(std::launch::async, [&] {
            for (size_t offset = 0; offset < text.size(); offset += Part) {
                if (!WriteAll(file, text.substr(offset, Part), static_cast<off_t>(offset))) {
                    return false;
                }
                written += Part;
            }
            return true;
        });
        for (int i = 0; i < 100 && written < 4 * Part; ++i) {
            std::this_thread::sleep_for(50ms);
        }
        result = Check(!Finishes(writes, 300ms) && written == 4 * Part, "the writer stops at the limit") && result;
        setup.link.Release();
        result = Check(writes.get() && fsync(file) == 0, "the writer goes on") && result;
        result = result && SameContent(ReadWhole(setup.server / "file"), text, "server");
        close(file);
        return result;
    });
}

// Packets are created at start and destroyed at the end: reads, writes and
// metadata in between only pass them around.
TEST(DelayedWriteTest, WorkCreatesNoPackets)
{
    RunWithSlowServer("packet_count", 37400, [](SlowServer& setup) {
        const std::string text = Pattern(20UL * 1024 * 1024, 5);
        bool result = Check(CreateWith(setup.server / "remote", text), "create on the server");
        const auto created = FastTransport::Protocol::Packet::GetCreatedCount();
        const auto destroyed = FastTransport::Protocol::Packet::GetDestroyedCount();

        auto reader = std::async(std::launch::async, [&] { return ReadWhole(setup.mount / "remote") == text; });
        for (int i = 0; i < 2; ++i) {
            const auto path = setup.mount / ("own" + std::to_string(i));
            result = Check(CreateWith(path, text) && SyncFile(path), "write") && result;
            result = Check(ReadWhole(path) == text, "read back") && result;
            result = Check(unlink(path.c_str()) == 0, "unlink") && result;
        }
        result = Check(reader.get(), "read") && result;

        result = Check(FastTransport::Protocol::Packet::GetCreatedCount() == created, "no packet was created") && result;
        result = Check(FastTransport::Protocol::Packet::GetDestroyedCount() == destroyed, "no packet was destroyed") && result;
        return result;
    });
}

// The client may stop only when the server has what it confirmed.
TEST(DelayedWriteTest, ChangesArriveAfterTheUnmount)
{
    RunWithSlowServer("delayed_unmount", 36800, [](SlowServer& setup) {
        const std::string text = Pattern(200000, 3);
        const int file = OpenNew(setup.mount / "file");
        std::filesystem::create_directory(setup.mount / "d");
        bool result = Check(file >= 0 && CreateWith(setup.mount / "d" / "gone", "x"), "create");
        auto& unsynced = setup.tree.GetUnsyncedChanges();
        result = Check(unsynced.WaitUntilSynced(5s), "nothing is left before") && result;

        setup.link.Hold();
        result = Check(WriteAll(file, text, 0) && close(file) == 0 && unlink((setup.mount / "d" / "gone").c_str()) == 0, "write, close, unlink") && result;
        result = Check(!unsynced.WaitUntilSynced(300ms), "the server lacks them") && result;
        // Together: fusermount may ask the server for the root's attributes.
        const auto unmount = std::async(std::launch::async, [&] { UnmountAt(setup.mount.c_str()); });
        setup.link.Release();
        unmount.wait();
        result = Check(unsynced.WaitUntilSynced(5s), "the server got them") && result;
        result = result && SameContent(ReadWhole(setup.server / "file"), text, "server");
        result = result && Check(!std::filesystem::exists(setup.server / "d" / "gone"), "unlinked on the server");
        return result;
    });
}

// The server refuses a write the client has confirmed: fsync tells, and the
// client goes back to what the server has.
TEST(DelayedWriteTest, FsyncReportsAFailedWrite)
{
    // Of this process, where the server runs. The writer is another one, or
    // its own kernel calls would fail.
    constexpr rlim_t Limit = 1024UL * 1024;
    rlimit old {};
    ASSERT_EQ(getrlimit(RLIMIT_FSIZE, &old), 0);
    auto* const oldHandler = std::signal(SIGXFSZ, SIG_IGN); // NOLINT(performance-no-int-to-ptr)
    RunWithSlowServer("delayed_error", 35900, [&](SlowServer& setup) {
        const auto file = setup.mount / "file";
        const rlimit low { .rlim_cur = Limit, .rlim_max = old.rlim_max };
        bool result = Check(setrlimit(RLIMIT_FSIZE, &low) == 0, "setrlimit");
        const auto write = [&](const char* options) {
            const std::string command = "ulimit -S -f unlimited; tr '\\0' x </dev/zero | dd iflag=fullblock bs=64k count=32 " + std::string(options) + " of=" + file.string();
            return std::system(command.c_str()); // NOLINT(bugprone-command-processor, cert-env33-c, concurrency-mt-unsafe)
        };
        result = Check(write("conv=fsync") != 0, "fsync after a write past the server's limit fails") && result;
        result = Check(setrlimit(RLIMIT_FSIZE, &old) == 0, "setrlimit back") && result;
        result = result && Check(std::filesystem::file_size(file) == Limit, "the size is the server's");
        result = result && SameContent(ReadWhole(file), std::string(Limit, 'x'), "the data is the server's");
        result = result && Check(write("conv=fsync") == 0, "a new handle does not get the old error");
        return result;
    });
    setrlimit(RLIMIT_FSIZE, &old);
    (void)std::signal(SIGXFSZ, oldHandler);
}

// The client has what it wrote.
TEST(DelayedWriteTest, WrittenDataIsReadWithoutTheServer)
{
    RunWithSlowServer("delayed_read_back", 42500, [](SlowServer& setup) {
        std::string text = Pattern(700UL * 1024, 5);
        const int file = OpenNew(setup.mount / "file");
        const int direct = open((setup.mount / "file").c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        bool result = Check(file >= 0 && direct >= 0 && fsync(file) == 0, "create");
        std::this_thread::sleep_for(300ms); // notifications about our own changes

        setup.link.Hold();
        auto work = std::async(std::launch::async, [&] {
            bool done = WriteAll(file, text, 0) && WriteAll(file, "over", 200000);
            text.replace(200000, 4, "over");
            std::string all(text.size(), '\0');
            std::size_t got = 0;
            while (done && got < all.size()) {
                const ssize_t count = pread(direct, all.data() + got, all.size() - got, static_cast<off_t>(got)); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                done = count > 0;
                got += static_cast<std::size_t>(std::max<ssize_t>(count, 0));
            }
            return done && SameContent(all, text, "read back") && SameContent(ReadWhole(setup.mount / "file"), text, "through the kernel's cache");
        });
        result = Check(Finishes(work, 10s), "the reads return while the server is out of reach") && result;
        setup.link.Release();
        result = Check(work.get(), "work") && result;
        result = Check(fsync(file) == 0, "fsync") && SameContent(ReadWhole(setup.server / "file"), text, "server") && result;
        close(file);
        close(direct);
        return result;
    });
}

// Both sides changed the file: the client's data stays where the client wrote,
// the rest is the server's.
TEST(DelayedWriteTest, BothSidesChangeAFile)
{
    RunWithSlowServer("delayed_conflict", 42800, [](SlowServer& setup) {
        std::string text = Pattern(300UL * 1024, 6);
        std::ofstream(setup.server / "file") << text;
        const int file = open((setup.mount / "file").c_str(), O_RDWR | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
        bool result = Check(file >= 0, "open") && SameContent(ReadWhole(setup.mount / "file"), text, "before");
        setup.link.Hold();
        result = Check(WriteAll(file, "client", 1000) && WriteAll(file, "client", 200000), "write") && result;
        {
            std::fstream other(setup.server / "file", std::ios::in | std::ios::out);
            other.seekp(1003) << "SERVER";
            other.seekp(100000) << "SERVER";
        }
        text.replace(1003, 6, "SERVER").replace(100000, 6, "SERVER").replace(1000, 6, "client").replace(200000, 6, "client");
        setup.link.Release();
        result = Check(fsync(file) == 0, "fsync") && SameContent(ReadWhole(setup.server / "file"), text, "server") && result;
        result = Check(WaitFor([&] { return ReadWhole(setup.mount / "file") == text; }), "the client sees both changes") && result;
        close(file);
        return result;
    });
}

// Every operation must see the ones before it, though the server is behind.
TEST(DelayedWriteTest, OwnChangesAreSeenAtOnce)
{
    RunWithSlowServer("delayed_model", 36200, [](SlowServer& setup) { // NOLINT(readability-function-cognitive-complexity)
        constexpr size_t MaxSize = 400UL * 1024;
        std::mt19937 random(12345 + testing::UnitTest::GetInstance()->random_seed()); // 0 without --gtest_shuffle // NOLINT(cert-msc32-c, cert-msc51-cpp)
        const auto pick = [&random](size_t limit) { return std::uniform_int_distribution<size_t>(0, limit - 1)(random); };
        auto path = setup.mount / "file0";
        std::string model;
        int file = OpenNew(path);
        // Past the kernel's cache, into the client's.
        const int direct = open(path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        bool result = Check(file >= 0 && direct >= 0, "open");
        setup.link.SetDelay(3ms);

        for (unsigned step = 0; result && step < 400; ++step) {
            const size_t action = pick(10);
            if (action < 5) {
                const size_t offset = pick(MaxSize);
                const std::string text = Pattern(1 + pick(action == 0 ? 100000 : 5000), step);
                model.resize(std::max(model.size(), offset + text.size()));
                model.replace(offset, text.size(), text);
                result = Check(WriteAll(file, text, static_cast<off_t>(offset)), "write");
            } else if (action < 7) {
                const size_t offset = pick(MaxSize);
                std::string text(1 + pick(100000), '\0');
                const ssize_t got = pread(action == 5 ? file : direct, text.data(), text.size(), static_cast<off_t>(offset));
                text.resize(static_cast<size_t>(std::max<ssize_t>(got, 0)));
                result = SameContent(text, offset < model.size() ? model.substr(offset, std::max(text.size(), std::min<size_t>(model.size() - offset, 1))) : "", action == 5 ? "read" : "direct read");
            } else if (action == 7) {
                struct stat info {};
                result = Check(fstat(file, &info) == 0 && std::cmp_equal(info.st_size, model.size()), "size");
            } else if (action == 8) {
                model.resize(pick(MaxSize));
                result = Check(ftruncate(file, static_cast<off_t>(model.size())) == 0, "truncate");
            } else {
                const auto renamed = setup.mount / ("file" + std::to_string(step));
                close(file);
                result = Check(rename(path.c_str(), renamed.c_str()) == 0, "rename");
                path = renamed;
                file = open(path.c_str(), O_RDWR | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
                result = result && Check(file >= 0, "open again");
            }
            if (!result) {
                std::cerr << "[test] at step " << step << ", action " << action << '\n';
            }
        }
        result = result && Check(fsync(file) == 0, "fsync") && SameContent(ReadWhole(setup.server / path.filename()), model, "server");
        close(file);
        close(direct);
        return result;
    });
}

// A file the client has cached is opened and read while the server is out of
// reach. Each open used to wait for it.
TEST(DelayedWriteTest, CachedFileIsOpenedWithoutTheServer)
{
    RunWithSlowServer("local_open", 37700, [](SlowServer& setup) {
        const std::string text = Pattern(300UL * 1024, 6);
        bool result = Check(CreateWith(setup.server / "file", text), "create on the server");
        result = result && SameContent(ReadWhole(setup.mount / "file"), text, "first read");
        // The notifications of the create on the server make the kernel forget the name.
        std::this_thread::sleep_for(500ms);
        result = result && SameContent(ReadWhole(setup.mount / "file"), text, "second read");

        setup.link.Hold();
        auto work = std::async(std::launch::async, [&] {
            const bool same = ReadWhole(setup.mount / "file") == text;
            const int file = open((setup.mount / "file").c_str(), O_WRONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
            const bool written = file >= 0 && WriteAll(file, "over", 10);
            close(file);
            return same && written;
        });
        result = Check(Finishes(work, 10s), "open, read, write and close do not wait") && result;
        setup.link.Release();
        result = Check(work.get(), "open, read, write, close") && result;

        std::string expected = text;
        expected.replace(10, 4, "over");
        result = Check(SyncFile(setup.mount / "file"), "fsync") && result;
        result = result && SameContent(ReadWhole(setup.server / "file"), expected, "server");
        return result && SameContent(ReadWhole(setup.mount / "file"), expected, "mount");
    });
}

// Whatever does not concern a file being written used to wait until all its
// unsent data was sent.
TEST(DelayedWriteTest, SmallRequestsOvertakeTheDataOfOtherFiles)
{
    RunWithSlowServer("overtake", 43600, [](SlowServer& setup) {
        // From the start: the client finds out how much the link holds.
        setup.link.SetRate(2UL * 1024 * 1024);
        std::filesystem::create_directory(setup.server / "dir");
        bool result = Check(CreateWith(setup.server / "dir" / "file", "content") && CreateWith(setup.server / "dir" / "other", "other"), "create on the server");
        const std::string text = Pattern(12UL * 1024 * 1024, 8);
        const int big = OpenNew(setup.mount / "big");
        result = Check(big >= 0 && fsync(big) == 0, "the server has the file") && result;
        // A request waits for the message being sent, so they are small here.
        constexpr std::size_t Part = 65536;
        for (std::size_t offset = 0; offset < text.size() && result; offset += Part) {
            result = Check(WriteAll(big, text.substr(offset, Part), static_cast<off_t>(offset)), "write");
        }

        // A lookup, an opendir, a listing, an open, a read and two closes.
        std::set<std::string> names;
        for (const auto& entry : std::filesystem::directory_iterator(setup.mount / "dir")) {
            names.insert(entry.path().filename());
        }
        result = Check(names == std::set<std::string> { "file", "other" }, "listing") && result;
        result = SameContent(ReadWhole(setup.mount / "dir" / "file"), "content", "read") && result;
        // The file being written has its size, whatever the server knows of it.
        bool found = false;
        for (const auto& entry : std::filesystem::directory_iterator(setup.mount)) {
            found = found || entry.path().filename() == "big";
        }
        struct stat attributes {};
        result = Check(found && stat((setup.mount / "big").c_str(), &attributes) == 0 && std::cmp_equal(attributes.st_size, text.size()), "size of the file being written") && result;
        result = Check(std::filesystem::file_size(setup.server / "big") < text.size() / 2, "nothing waited for the data") && result;

        setup.link.SetRate(0);
        result = Check(fsync(big) == 0, "fsync") && result;
        close(big);
        return SameContent(ReadWhole(setup.server / "big"), text, "server") && SameContent(ReadWhole(setup.mount / "big"), text, "mount") && result;
    });
}

// It waited for everything written before, the data of other files too.
TEST(DelayedWriteTest, FsyncWaitsOnlyForItsOwnFile)
{
    RunWithSlowServer("fsync_own", 45000, [](SlowServer& setup) {
        // From the start: the client finds out how much the link holds.
        setup.link.SetRate(2UL * 1024 * 1024);
        bool result = Check(CreateWith(setup.server / "known", "old content"), "create on the server");
        const std::string text = Pattern(12UL * 1024 * 1024, 11);
        const int big = OpenNew(setup.mount / "big");
        const int known = open((setup.mount / "known").c_str(), O_RDWR | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        result = Check(big >= 0 && known >= 0 && fsync(big) == 0, "the server has the file") && result;
        constexpr std::size_t Part = 65536;
        for (std::size_t offset = 0; offset < text.size() && result; offset += Part) {
            result = Check(WriteAll(big, text.substr(offset, Part), static_cast<off_t>(offset)), "write");
        }

        result = Check(WriteAll(known, "new", 0) && ftruncate(known, 5) == 0 && WriteAll(known, "end", 5) && fsync(known) == 0, "fsync of a changed file") && result;
        result = SameContent(ReadWhole(setup.server / "known"), "new cend", "changed") && result;
        const int fresh = OpenNew(setup.mount / "fresh");
        result = Check(fresh >= 0 && WriteAll(fresh, "fresh", 0) && fsync(fresh) == 0, "fsync of a new file") && result;
        result = SameContent(ReadWhole(setup.server / "fresh"), "fresh", "new") && result;
        result = Check(std::filesystem::file_size(setup.server / "big") < text.size() / 2, "nothing waited for the data") && result;

        // What follows it on the server too.
        result = Check(WriteAll(fresh, "FR", 0), "write again") && result;
        result = Check(rename((setup.mount / "fresh").c_str(), (setup.mount / "known").c_str()) == 0, "rename") && result;
        setup.link.SetRate(0);
        result = Check(fsync(fresh) == 0 && fsync(big) == 0, "fsync") && result;
        close(fresh);
        close(known);
        close(big);
        result = Check(!std::filesystem::exists(setup.server / "fresh"), "the old name") && result;
        return SameContent(ReadWhole(setup.server / "known"), "FResh", "renamed") && SameContent(ReadWhole(setup.server / "big"), text, "server") && result;
    });
}

// The data of a write stays in the packets it was read into, for the network, the
// cache and the log. They are used again and again, and no others are created.
TEST(DelayedWriteTest, PacketsOfWritesComeBack)
{
    RunWithSlowServer("write_packets", 45700, [](SlowServer& setup) {
        const auto pool = dynamic_cast<FastTransport::TaskQueue::IClientTaskScheduler&>(*RemoteFileSystem::scheduler).GetSendPool();
        const int file = OpenNew(setup.mount / "file");
        // The server creates its packets when the client has connected.
        bool result = Check(file >= 0 && fsync(file) == 0, "create");
        const std::size_t created = Packet::GetCreatedCount();
        // More than the packets that are left hold.
        auto others = pool->Take({}, 1, 22000, 0, 0ms);
        const std::size_t free = pool->CountFree();
        std::string text = Pattern(12UL * 1024 * 1024, 12);
        result = Check(free * MaxPayloadSize < text.size(), "the packets are used again") && result;
        constexpr std::array<std::size_t, 6> Sizes { 1, 1200, 4096, 65536, 100001, 1024UL * 1024 };
        for (std::size_t offset = 0, index = 0; offset < text.size() && result; offset += Sizes.at(index++ % Sizes.size())) {
            result = Check(WriteAll(file, text.substr(offset, Sizes.at(index % Sizes.size())), static_cast<off_t>(offset)), "write");
        }
        // Over what is cached and maybe being sent.
        for (std::size_t offset = 777; offset < text.size() && result; offset += 1'500'000) {
            text.replace(offset, 5, "again");
            result = Check(WriteAll(file, "again", static_cast<off_t>(offset)), "write over it");
        }
        result = Check(fsync(file) == 0, "fsync") && result;
        close(file);
        result = SameContent(ReadWhole(setup.server / "file"), text, "server") && result;
        result = SameContent(ReadWhole(setup.mount / "file"), text, "mount") && result;
        const std::string more = "no packet was created: " + std::to_string(Packet::GetCreatedCount() - created);
        result = Check(Packet::GetCreatedCount() == created, more.c_str()) && result;
        // Those the main queue keeps for the next requests.
        constexpr std::size_t Kept = 1300;
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (pool->CountFree() + Kept < free && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(10ms);
        }
        const std::string counts = "the packets came back: " + std::to_string(pool->CountFree()) + " of " + std::to_string(free);
        result = Check(pool->CountFree() + Kept >= free, counts.c_str()) && result;
        pool->GiveBack(std::move(others));
        return result;
    });
}

// A write that waits for free packets holds a thread of libfuse, which had 10.
TEST(DelayedWriteTest, ReadsGoOnWhileWritesWaitForPackets)
{
    RunWithSlowServer("no_packets", 46000, [](SlowServer& setup) {
        const std::string text = Pattern(300000, 13);
        const int known = OpenNew(setup.mount / "known");
        bool result = Check(known >= 0 && WriteAll(known, text, 0) && fsync(known) == 0, "write");
        constexpr std::size_t Writers = 20;
        std::vector<int> files;
        files.reserve(Writers);
        for (std::size_t i = 0; i < Writers; ++i) {
            files.push_back(OpenNew(setup.mount / ("file" + std::to_string(i))));
        }
        result = Check(fsync(files.back()) == 0, "create") && result;

        const auto pool = dynamic_cast<FastTransport::TaskQueue::IClientTaskScheduler&>(*RemoteFileSystem::scheduler).GetSendPool();
        auto packets = pool->TakeAll();
        std::vector<std::future<bool>> writes;
        writes.reserve(files.size());
        for (const int file : files) {
            writes.push_back(std::async(std::launch::async, [file, &text] { return WriteAll(file, text, 0); }));
        }
        result = Check(!Finishes(writes.back(), 300ms), "the writes wait") && result;
        auto read = std::async(std::launch::async, [known, &text] {
            std::string bytes(text.size(), ' ');
            return posix_fadvise(known, 0, 0, POSIX_FADV_DONTNEED) == 0 && pread(known, bytes.data(), bytes.size(), 0) == static_cast<ssize_t>(bytes.size()) && bytes == text;
        });
        result = Check(Finishes(read, 5s), "a read does not") && result;
        pool->GiveBack(std::move(packets));
        result = Check(read.get(), "read") && result;
        for (std::size_t i = 0; i < Writers; ++i) {
            result = Check(writes[i].get() && fsync(files[i]) == 0, "write in the end") && result;
            close(files[i]);
        }
        close(known);
        return SameContent(ReadWhole(setup.server / "file7"), text, "server") && result;
    });
}

// What concerns a file does not overtake its changes.
TEST(DelayedWriteTest, RequestsAboutAChangedFileKeepTheirOrder)
{
    RunWithSlowServer("keep_order", 43900, [](SlowServer& setup) {
        // From the start: the client finds out how much the link holds.
        setup.link.SetRate(4UL * 1024 * 1024);
        std::filesystem::create_directory(setup.server / "dir");
        std::string text = Pattern(3000000, 9);
        bool result = Check(CreateWith(setup.server / "dir" / "file", text), "create on the server");
        const int big = OpenNew(setup.mount / "big");
        result = Check(big >= 0 && fsync(big) == 0, "the server has the file") && result;
        result = Check(WriteAll(big, Pattern(6UL * 1024 * 1024, 10), 0), "write") && result;

        const int file = open((setup.mount / "dir" / "file").c_str(), O_RDWR | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        text.replace(1500000, 4, "over");
        text += "end";
        result = Check(file >= 0 && WriteAll(file, "over", 1500000) && WriteAll(file, "end", 3000000), "write to a file nothing of which is cached") && result;
        result = Check(rename((setup.mount / "dir" / "file").c_str(), (setup.mount / "dir" / "new").c_str()) == 0, "rename") && result;
        result = Check(mkdir((setup.mount / "made").c_str(), 0755) == 0 && !std::filesystem::exists(setup.mount / "made" / "none"), "a name in a directory the server does not have") && result;
        std::set<std::string> names;
        for (const auto& entry : std::filesystem::directory_iterator(setup.mount / "dir")) {
            names.insert(entry.path().filename());
        }
        result = Check(names == std::set<std::string> { "new" }, "listing after a rename") && result;
        result = SameContent(ReadWhole(setup.mount / "dir" / "new"), text, "mount") && result;
        close(file);
        close(big);
        return Check(SyncFile(setup.mount / "dir" / "new"), "fsync") && SameContent(ReadWhole(setup.server / "dir" / "new"), text, "server") && result;
    });
}

// The kernel keeps its pages over an open now, so a change made on the server
// has to reach them in another way.
TEST(DelayedWriteTest, ReopenedFileShowsChangesOfTheServer)
{
    RunWithSlowServer("reopen_changes", 38000, [](SlowServer& setup) {
        bool result = true;
        for (unsigned round = 0; result && round < 5; ++round) {
            // The same size: only the content tells.
            const std::string text = Pattern(200000, round);
            result = Check(CreateWith(setup.server / "file", text), "write on the server");
            const auto deadline = std::chrono::steady_clock::now() + 5s;
            while (ReadWhole(setup.mount / "file") != text && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(10ms);
            }
            result = result && SameContent(ReadWhole(setup.mount / "file"), text, "mount");
        }
        return result;
    });
}

// The server refuses an open the application was told succeeded: the read
// fails (the kernel makes EIO of every error of a read it caches), and the next
// open tells the reason.
TEST(DelayedWriteTest, RefusedOpenIsReported)
{
    if (geteuid() == 0) {
        GTEST_SKIP() << "root may open every file";
    }
    RunWithSlowServer("refused_open", 38300, [](SlowServer& setup) {
        bool result = Check(CreateWith(setup.server / "file", "secret") && chmod((setup.server / "file").c_str(), 0) == 0, "create on the server");
        const int file = open((setup.mount / "file").c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        result = Check(file >= 0, "the first open does not wait") && result;
        std::array<char, 16> buffer {};
        result = Check(read(file, buffer.data(), buffer.size()) == -1 && errno == EIO, "read") && result;
        result = Check(open((setup.mount / "file").c_str(), O_RDONLY | O_CLOEXEC) == -1 && errno == EACCES, "the next open") && result; // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        close(file);
        return result;
    });
}

// The server is out of reach for longer than the client is ready to wait. The
// fsync used to wait forever. What was written still gets to the server later.
TEST(DelayedWriteTest, FsyncFailsWhenTheServerIsSilent)
{
    RunWithSlowServer("silent_server", 38600, [](SlowServer& setup) {
        const std::string text = Pattern(100000, 1);
        const int file = OpenNew(setup.mount / "file");
        bool result = Check(file >= 0, "create");
        // Above KeepAliveInterval: an idle server is not a silent one.
        setup.tree.SetServerTimeout(5s);
        std::this_thread::sleep_for(6s);
        result = Check(fsync(file) == 0, "fsync after a pause") && result;

        setup.link.Hold();
        result = Check(WriteAll(file, text, 0), "write") && result;
        auto sync = std::async(std::launch::async, [&] { return fsync(file) == -1 ? errno : 0; });
        const bool failed = Finishes(sync, 15s);
        setup.link.Release();
        result = Check(failed, "fsync gives up") && result;
        result = Check(sync.get() == EIO, "fsync fails with EIO") && result;

        result = Check(fsync(file) == 0, "fsync when the server is back") && result;
        result = result && SameContent(ReadWhole(setup.server / "file"), text, "server");
        close(file);
        return result;
    });
}

// It was not offered to the kernel, which then reports success for nothing.
TEST(DelayedWriteTest, FsyncOfADirectoryWaitsForItsEntries)
{
    RunWithSlowServer("fsync_dir", 38900, [](SlowServer& setup) {
        std::filesystem::create_directory(setup.mount / "d");
        const int file = OpenNew(setup.mount / "d" / "file");
        close(file);
        const int directory = open((setup.mount / "d").c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        bool result = Check(file >= 0 && directory >= 0, "create and open");

        setup.link.Hold();
        // The client answers this one at once.
        result = Check(unlink((setup.mount / "d" / "file").c_str()) == 0, "unlink") && result;
        auto sync = std::async(std::launch::async, [&] { return fsync(directory); });
        result = Check(!Finishes(sync, 300ms), "fsync waits for the server") && result;
        setup.link.Release();
        result = Check(sync.get() == 0, "fsync of a directory") && result;
        result = Check(!std::filesystem::exists(setup.server / "d" / "file"), "the server has the change") && result;
        close(directory);
        return result;
    });
}

namespace {

// A server that connects to the client, as the real one does, and can be
// stopped and started again. What it knows is gone then, its directory is not.
class RestartableServer {
public:
    RestartableServer(uint16_t port, uint16_t clientPort, std::string root, std::string cacheDir)
        : _port(port)
        , _clientPort(clientPort)
        , _root(std::move(root))
        , _cacheDir(std::move(cacheDir))
    {
        Start();
    }

    void Start()
    {
        _thread = std::jthread([this](std::stop_token stop) {
            FastTransportContext context(ConnectionAddr("127.0.0.1", _port));
            const IConnection::Ptr connection = context.Connect(ConnectionAddr("127.0.0.1", _clientPort));
            connection->AddFreeRecvPackets(UDPQueue::CreateBuffers(FastTransport::Test::RecvBufferCount));
            connection->AddFreeSendPackets(UDPQueue::CreateBuffers(FastTransport::Test::SendBufferCount));
            FileTree fileTree(std::filesystem::path { _root }, std::filesystem::path { _cacheDir });
            ServerTaskScheduler scheduler(*connection, fileTree);
            scheduler.Schedule(std::make_unique<FastTransport::TaskQueue::InotifyWatcherJob>(_root, fileTree, scheduler));
            scheduler.Schedule(ServerMessageTypeReadJob::Create(fileTree, IPacket::List()));
            scheduler.Wait(stop);
        });
    }

    void Stop()
    {
        _thread.request_stop();
        _thread.join();
    }
    [[nodiscard]] bool IsRunning() const { return _thread.joinable(); }

private:
    uint16_t _port;
    uint16_t _clientPort;
    std::string _root;
    std::string _cacheDir;
    std::jthread _thread;
};

// Runs on the main queue, which owns the journal.
class CrashJob : public FastTransport::TaskQueue::FuseNetworkJob {
public:
    CrashJob(FastTransport::TaskQueue::ChangeJournal& journal, std::promise<void>& done)
        : _journal(journal)
        , _done(done)
    {
    }
    Message ExecuteMain(std::stop_token /*stop*/, Writer& /*writer*/) override
    {
        _journal.Abandon(false);
        _done.set_value();
        return {};
    }

private:
    FastTransport::TaskQueue::ChangeJournal& _journal; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::promise<void>& _done; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
};

struct RestartSetup {
    UdpProxy& link; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    RestartableServer& remote; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::filesystem::path mount;
    std::filesystem::path server;
    // From here on the client leaves nothing behind, as if it had crashed.
    std::function<void()> crash;
    FastTransport::TaskQueue::ChangeJournal& journal; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
} __attribute__((aligned(128)));

// One client after another, each with its own mount, for one server. They have
// one journal, or that in `journals`.
void RunWithRestartableServer(const std::string& name, uint16_t clientPort, const std::vector<std::function<bool(RestartSetup&)>>& clients, const std::vector<std::string>& journals)
{
    const std::string mountPoint = "/tmp/mnt_" + name;
    const std::string cacheDir = "/tmp/" + name + "_cache";
    const std::string serverRoot = "/tmp/" + name + "_server";
    std::filesystem::remove_all(serverRoot);
    std::filesystem::create_directories(serverRoot);
    const auto proxyPort = static_cast<uint16_t>(clientPort - 100);
    const auto serverPort = static_cast<uint16_t>(clientPort - 200);
    UdpProxy link(proxyPort, clientPort, serverPort);
    RestartableServer remote(serverPort, proxyPort, serverRoot, cacheDir + "_server");

    const std::string journalRoot = "/tmp/" + name + "_journal";
    std::filesystem::remove_all(journalRoot);
    for (std::size_t i = 0; i < clients.size(); ++i) {
        const auto& body = clients[i];
        const auto journalDir = std::filesystem::path(journalRoot) / (journals.empty() ? "one" : journals.at(i));
        PrepareTestDirectories(mountPoint.c_str(), cacheDir.c_str());
        link.DropAnswers(false);
        if (!remote.IsRunning()) {
            remote.Start();
        }
        std::atomic<bool> result { false };
        std::atomic<bool> done { false };
        std::jthread client([&](std::stop_token stop) {
            FastTransportContext context(ConnectionAddr("127.0.0.1", clientPort));
            const IConnection::Ptr connection = context.Accept(stop);
            if (connection == nullptr) {
                return;
            }
            connection->AddFreeRecvPackets(UDPQueue::CreateBuffers(FastTransport::Test::RecvBufferCount));
            connection->AddFreeSendPackets(UDPQueue::CreateBuffers(FastTransport::Test::SendBufferCount));
            FileTree fileTree(std::filesystem::path { serverRoot }, std::filesystem::path { cacheDir });
            FastTransport::TaskQueue::ChangeJournal journal(journalDir);
            auto filesystem = std::make_unique<RemoteFileSystem>(mountPoint.c_str());
            auto scheduler = std::make_unique<ClientTaskScheduler>(*connection, fileTree, &journal);
            scheduler->Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));
            RemoteFileSystem::scheduler = scheduler.get();
            filesystem->Init();
            RemoteFileSystem::notifier = filesystem->GetNotifier();
            filesystem->Start(stop);
            bool hasCrashed = false;
            RestartSetup setup {
                .link = link,
                .remote = remote,
                .mount = mountPoint,
                .server = serverRoot,
                .crash = [&] {
                    std::promise<void> crashed;
                    scheduler->Schedule(std::make_unique<CrashJob>(journal, crashed));
                    crashed.get_future().wait();
                    hasCrashed = true;
                },
                .journal = journal,
            };
            result = body(setup);
            // The kernel sends the releases of closed files on its own time, and
            // drops them when the filesystem is unmounted.
            std::this_thread::sleep_for(200ms);
            RemoteFileSystem::notifier = nullptr;
            done = true;
            UnmountAt(mountPoint.c_str());
            scheduler->Wait(stop);
            scheduler.reset();
            filesystem.reset();
            EXPECT_TRUE(hasCrashed || fileTree.GetOpenFiles().empty()) << "handles that were closed would be opened again";
        });
        const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(45s);
        while (!done && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(20ms);
        }
        if (!done) {
            ADD_FAILURE() << name << ": deadline exceeded";
            link.DropAnswers(false);
            link.Release();
            AbortAllFuseConnections();
            LazyUnmountAt(mountPoint.c_str());
        }
        std::this_thread::sleep_for(1s); // the answers to releases: nothing waits for them
        client.request_stop();
        client.join();
        EXPECT_TRUE(result);
    }
    if (remote.IsRunning()) {
        remote.Stop();
    }
}

void RunWithRestartableServer(const std::string& name, uint16_t clientPort, const std::vector<std::function<bool(RestartSetup&)>>& clients)
{
    RunWithRestartableServer(name, clientPort, clients, {});
}

} // namespace

// The server is stopped and started again under a mounted filesystem. Open
// files and directories, unsynced data and waiting calls all go on.
TEST(ServerRestartTest, WorkGoesOn)
{
    RunWithRestartableServer("server_restart", 39200, {
                                                          [](RestartSetup& setup) {
                                                              const auto& mount = setup.mount;
                                                              std::filesystem::create_directories(setup.server / "deep" / "er");
                                                              std::ofstream(setup.server / "deep" / "er" / "old") << "old content";
                                                              std::string text = Pattern(300000, 1);
                                                              const int file = OpenNew(mount / "file");
                                                              const int reader = open((mount / "deep" / "er" / "old").c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
                                                              const int directory = open((mount / "deep").c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
                                                              bool result = Check(file >= 0 && reader >= 0 && directory >= 0 && WriteAll(file, text, 0) && fsync(file) == 0, "before");

                                                              for (int round = 0; round < 2 && result; ++round) {
                                                                  const std::string number = std::to_string(round);
                                                                  setup.remote.Stop();
                                                                  const std::string more = Pattern(200000, 2 + static_cast<unsigned>(round));
                                                                  result = Check(WriteAll(file, more, static_cast<off_t>(text.size())), "write without the server") && result;
                                                                  text += more;
                                                                  auto create = std::async(std::launch::async, [&] { return mkdir((mount / "deep" / ("new" + number)).c_str(), 0755) == 0; });
                                                                  auto read = std::async(std::launch::async, [&] {
                                                                      std::string content(11, '\0');
                                                                      return pread(reader, content.data(), content.size(), 0) == 11 && content == "old content";
                                                                  });
                                                                  auto sync = std::async(std::launch::async, [&] { return fsync(file); });
                                                                  std::this_thread::sleep_for(300ms);
                                                                  result = Check(!Finishes(create, 0ms) && !Finishes(sync, 0ms), "calls wait for the server") && result;
                                                                  setup.remote.Start();
                                                                  result = Check(Finishes(create, 20s) && create.get(), "mkdir") && result;
                                                                  result = Check(Finishes(read, 20s) && read.get(), "read by the old handle") && result;
                                                                  result = Check(Finishes(sync, 20s) && sync.get() == 0, "fsync") && result;
                                                                  result = result && SameContent(ReadWhole(setup.server / "file"), text, "server");
                                                                  result = Check(std::filesystem::is_directory(setup.server / "deep" / ("new" + number)), "the directory is on the server") && result;
                                                                  result = Check(fsync(directory) == 0, "the old handle of a directory") && result;
                                                                  result = Check(rename((mount / "deep" / ("new" + number)).c_str(), (mount / ("moved" + number)).c_str()) == 0, "rename") && result;
                                                                  result = Check(unlink((mount / "deep" / "er" / "none").c_str()) == -1 && errno == ENOENT, "a name that is not there") && result;
                                                                  // Someone else's change is still noticed.
                                                                  std::ofstream(setup.server / "deep" / ("other" + number)) << "x";
                                                                  result = Check(WaitFor([&] { return std::filesystem::exists(mount / "deep" / ("other" + number)); }), "a file made on the server") && result;
                                                              }
                                                              close(file);
                                                              close(reader);
                                                              close(directory);
                                                              return result;
                                                          },
                                                      });
}

// The kernel forgets attributes after a second. For the root it then asked the
// server, and with default_permissions (always, if root mounts) it does so on the
// way to any file: nothing in the mount answered any more.
TEST(ServerRestartTest, KnownFilesDoNotNeedTheServer)
{
    RunWithRestartableServer("server_away", 47800, {
                                                       [](RestartSetup& setup) {
                                                           const auto& mount = setup.mount;
                                                           std::filesystem::create_directory(mount / "dir");
                                                           const int file = OpenNew(mount / "dir" / "file");
                                                           struct stat attributes {};
                                                           bool result = Check(file >= 0 && WriteAll(file, "0123456789", 0) && fsync(file) == 0 && stat(mount.c_str(), &attributes) == 0, "before");
                                                           std::this_thread::sleep_for(500ms); // notifications about our own changes
                                                           // The listing tells which names are free.
                                                           const auto listed = std::distance(std::filesystem::directory_iterator(mount), std::filesystem::directory_iterator {});
                                                           result = Check(listed == 1 && stat(mount.c_str(), &attributes) == 0 && stat((mount / "dir" / "file").c_str(), &attributes) == 0, "all is known") && result;
                                                           setup.remote.Stop();
                                                           std::this_thread::sleep_for(1500ms);
                                                           auto root = std::async(std::launch::async, [&] { struct stat now {}; return stat(mount.c_str(), &now) == 0; });
                                                           auto known = std::async(std::launch::async, [&] { return SameContent(ReadWhole(mount / "dir" / "file"), "0123456789", "a known file"); });
                                                           auto made = std::async(std::launch::async, [&] { return mkdir((mount / "new").c_str(), 0755) == 0; });
                                                           result = Check(Finishes(root, 5s) && root.get(), "the root") && result;
                                                           result = Check(Finishes(known, 5s) && known.get(), "read") && result;
                                                           result = Check(Finishes(made, 5s) && made.get(), "mkdir") && result;
                                                           setup.remote.Start();
                                                           result = Check(fsync(file) == 0 && std::filesystem::exists(setup.server / "new"), "after the start") && result;
                                                           close(file);
                                                           return result;
                                                       },
                                                   });
}

// The server did everything, but its answers were lost, and then it was
// started anew: doing it again must not make an error of it.
TEST(ServerRestartTest, WhatWasDoneIsNotDoneTwice)
{
    RunWithRestartableServer("server_restart_done", 39500, {
                                                               [](RestartSetup& setup) {
                                                                   const auto& mount = setup.mount;
                                                                   const auto& server = setup.server;
                                                                   // One each: a waiting call locks its directory. Made here, so that the
                                                                   // client knows what is in them: the kernel looks names up before it
                                                                   // changes them, and the server's answer to that would be lost.
                                                                   for (const char* name : { "0", "1", "2", "3" }) {
                                                                       std::filesystem::create_directory(mount / name);
                                                                   }
                                                                   std::ofstream(mount / "3" / "gone") << "x";
                                                                   const int file = OpenNew(mount / "0" / "a");
                                                                   const std::string text = Pattern(100000, 3);
                                                                   bool result = Check(file >= 0 && std::filesystem::exists(mount / "3" / "gone") && fsync(file) == 0, "before");
                                                                   std::this_thread::sleep_for(300ms); // notifications about our own changes
                                                                   setup.link.DropAnswers(true);
                                                                   result = Check(WriteAll(file, text, 0), "write") && result;
                                                                   auto renamed = std::async(std::launch::async, [&] { return rename((mount / "0" / "a").c_str(), (mount / "0" / "b").c_str()); });
                                                                   result = Check(WaitFor([&] { return std::filesystem::exists(server / "0" / "b"); }), "the server renamed it") && result;
                                                                   auto made = std::async(std::launch::async, [&] { return mkdir((mount / "1" / "dir").c_str(), 0755); });
                                                                   auto created = std::async(std::launch::async, [&] { return open((mount / "2" / "new").c_str(), O_CREAT | O_EXCL | O_RDWR | O_CLOEXEC, 0600); }); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
                                                                   auto removed = std::async(std::launch::async, [&] { return unlink((mount / "3" / "gone").c_str()); });
                                                                   result = Check(WaitFor([&] { return std::filesystem::exists(server / "1" / "dir") && std::filesystem::exists(server / "2" / "new") && !std::filesystem::exists(server / "3" / "gone"); }), "the server did it all") && result;
                                                                   setup.remote.Stop();
                                                                   setup.link.DropAnswers(false);
                                                                   setup.remote.Start();

                                                                   result = Check(Finishes(renamed, 20s) && renamed.get() == 0, "rename") && result;
                                                                   result = Check(Finishes(made, 20s) && made.get() == 0, "mkdir") && result;
                                                                   result = Check(Finishes(removed, 20s) && removed.get() == 0, "unlink") && result;
                                                                   const int fresh = Finishes(created, 20s) ? created.get() : -1;
                                                                   result = Check(fresh >= 0 && WriteAll(fresh, "fresh", 0) && fsync(fresh) == 0, "create") && result;
                                                                   result = Check(fsync(file) == 0, "fsync of the renamed file") && result;
                                                                   result = result && SameContent(ReadWhole(server / "0" / "b"), text, "server") && SameContent(ReadWhole(mount / "0" / "b"), text, "mount");
                                                                   result = result && SameContent(ReadWhole(server / "2" / "new"), "fresh", "created");
                                                                   result = Check(!std::filesystem::exists(mount / "0" / "a") && !std::filesystem::exists(server / "0" / "a"), "the old name is gone") && result;
                                                                   close(file);
                                                                   close(fresh);
                                                                   return result;
                                                               },
                                                           });
}

// An fsync had some changes done before earlier ones: only those earlier ones
// are left for the new server.
TEST(ServerRestartTest, WhatAnFsyncHurriedIsNotDoneTwice)
{
    RunWithRestartableServer("restart_hurried", 45300, {
                                                           [](RestartSetup& setup) {
                                                               const auto& mount = setup.mount;
                                                               const auto& server = setup.server;
                                                               setup.link.SetRate(2UL * 1024 * 1024);
                                                               const std::string text = Pattern(8UL * 1024 * 1024, 12);
                                                               const int big = OpenNew(mount / "big");
                                                               bool result = Check(big >= 0 && fsync(big) == 0, "before");
                                                               constexpr std::size_t Part = 65536;
                                                               for (std::size_t offset = 0; offset < text.size() && result; offset += Part) {
                                                                   result = Check(WriteAll(big, text.substr(offset, Part), static_cast<off_t>(offset)), "write");
                                                               }
                                                               const int file = OpenNew(mount / "file");
                                                               result = Check(file >= 0 && WriteAll(file, "first content", 0) && fsync(file) == 0, "fsync") && result;
                                                               // The server has not done these.
                                                               result = Check(WriteAll(file, "FIRST", 0) && ftruncate(file, 7) == 0, "change it again") && result;
                                                               result = Check(std::filesystem::file_size(server / "big") < text.size() / 2, "nothing waited for the data") && result;
                                                               setup.remote.Stop();
                                                               result = SameContent(ReadWhole(server / "file"), "first content", "as of the fsync") && result;
                                                               setup.link.SetRate(0);
                                                               setup.remote.Start();

                                                               result = Check(fsync(file) == 0 && fsync(big) == 0, "fsync after the start") && result;
                                                               close(file);
                                                               close(big);
                                                               return SameContent(ReadWhole(server / "file"), "FIRST c", "server") && SameContent(ReadWhole(server / "big"), text, "big") && result;
                                                           },
                                                       });
}

// Nothing answers an open the client did not wait for. Once a later request
// was answered the client no longer sent it again, but told the new server of
// the file only if a change had come after it.
TEST(ServerRestartTest, FileOpenedAfterTheLastChangeStaysOpen)
{
    RunWithRestartableServer("server_restart_open", 43300, {
                                                               [](RestartSetup& setup) {
                                                                   std::ofstream(setup.server / "file") << "0123456789";
                                                                   bool result = SameContent(ReadWhole(setup.mount / "file"), "0123456789", "before");
                                                                   std::this_thread::sleep_for(500ms);
                                                                   result = SameContent(ReadWhole(setup.mount / "file"), "0123456789", "the attributes are known") && result;
                                                                   const int file = open((setup.mount / "file").c_str(), O_RDWR | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
                                                                   result = Check(file >= 0 && !std::filesystem::exists(setup.mount / "none"), "open, and an answer after it") && result;
                                                                   setup.remote.Stop();
                                                                   setup.remote.Start();
                                                                   result = Check(WriteAll(file, "AB", 2) && fsync(file) == 0, "write through the open file") && result;
                                                                   close(file);
                                                                   return SameContent(ReadWhole(setup.server / "file"), "01AB456789", "server") && result;
                                                               },
                                                           });
}

// The client's disk is slow: everything else went on hold with the journal.
TEST(ServerRestartTest, SlowJournalHoldsUpOnlyChanges)
{
    RunWithRestartableServer("slow_journal", 44300, {
                                                        [](RestartSetup& setup) {
                                                            const auto& mount = setup.mount;
                                                            std::ofstream(setup.server / "other") << "other";
                                                            const int file = OpenNew(mount / "file");
                                                            const std::string text = Pattern(100000, 5);
                                                            bool result = Check(file >= 0 && WriteAll(file, text, 0) && fsync(file) == 0, "before");
                                                            for (const char* name : { "1", "2", "3", "4" }) {
                                                                result = Check(mkdir((mount / name).c_str(), 0755) == 0, name) && result;
                                                            }
                                                            std::ofstream(mount / "3" / "old") << "x";
                                                            result = Check(fsync(file) == 0, "all is on the server") && result;

                                                            // The server has it before the disk does.
                                                            setup.journal.Pause(true);
                                                            result = Check(WriteAll(file, "first", 0) && mkdir((mount / "1" / "dir").c_str(), 0755) == 0, "the server's answer is enough") && result;
                                                            result = Check(fsync(file) == 0, "fsync") && result;

                                                            // Neither has it: the application must not be told that it is done.
                                                            setup.link.DropAnswers(true);
                                                            auto written = std::async(std::launch::async, [&] { return WriteAll(file, "second", 10); });
                                                            auto made = std::async(std::launch::async, [&] { return mkdir((mount / "2" / "dir").c_str(), 0755) == 0; });
                                                            auto removed = std::async(std::launch::async, [&] { return unlink((mount / "3" / "old").c_str()) == 0; });
                                                            auto created = std::async(std::launch::async, [&] { return OpenNew(mount / "4" / "new"); });
                                                            std::this_thread::sleep_for(500ms);
                                                            result = Check(!Finishes(written, 0ms) && !Finishes(made, 0ms) && !Finishes(removed, 0ms) && !Finishes(created, 0ms), "changes wait") && result;
                                                            setup.journal.Pause(false);
                                                            result = Check(Finishes(written, 10s) && written.get() && Finishes(made, 10s) && made.get() && Finishes(removed, 10s) && removed.get(), "until they are in the journal") && result;
                                                            const int fresh = Finishes(created, 10s) ? created.get() : -1;
                                                            result = Check(fresh >= 0, "create") && result;

                                                            // Requests that change nothing do not wait for the disk.
                                                            setup.link.DropAnswers(false);
                                                            result = Check(fsync(file) == 0, "fsync after the link is back") && result;
                                                            setup.journal.Pause(true);
                                                            auto truncated = std::async(std::launch::async, [&] { return ftruncate(file, 50000) == 0; });
                                                            result = SameContent(ReadWhole(mount / "other"), "other", "read") && result;
                                                            result = Check(Finishes(truncated, 10s) && truncated.get(), "truncate") && result;
                                                            setup.journal.Pause(false);

                                                            std::string expected = text.substr(0, 50000);
                                                            expected.replace(0, 5, "first").replace(10, 6, "second");
                                                            result = Check(fsync(file) == 0 && close(file) == 0 && close(fresh) == 0, "the end") && result;
                                                            return SameContent(ReadWhole(setup.server / "file"), expected, "server") && result;
                                                        },
                                                    });
}

// The file was unlinked, and only the application's handle was left: that is
// lost with the server. It must not hold up the rest.
TEST(ServerRestartTest, UnlinkedOpenFileFails)
{
    RunWithRestartableServer("server_restart_unlinked", 39800, {
                                                                   [](RestartSetup& setup) {
                                                                       const int gone = OpenNew(setup.mount / "gone");
                                                                       const int kept = OpenNew(setup.mount / "kept");
                                                                       bool result = Check(gone >= 0 && kept >= 0 && unlink((setup.mount / "gone").c_str()) == 0 && fsync(gone) == 0, "before");
                                                                       setup.remote.Stop();
                                                                       result = Check(WriteAll(gone, "lost", 0) && WriteAll(kept, "kept", 0), "write") && result;
                                                                       setup.remote.Start();
                                                                       result = Check(fsync(kept) == 0, "fsync of the other file") && result;
                                                                       result = Check(fsync(gone) == -1, "fsync of the unlinked file fails") && result;
                                                                       close(gone);
                                                                       close(kept);
                                                                       result = result && SameContent(ReadWhole(setup.server / "kept"), "kept", "server");
                                                                       return result;
                                                                   },
                                                               });
}

// The server outlives its client and serves the next one.
TEST(ServerRestartTest, ClientStartsAnew)
{
    const auto client = [](RestartSetup& setup) {
        std::error_code error;
        const bool again = std::filesystem::exists(setup.mount / "file", error);
        bool result = Check(again == std::filesystem::exists(setup.server / "file") && !error, "the mount shows the server");
        const int file = OpenNew(setup.mount / "file");
        result = Check(file >= 0 && WriteAll(file, again ? "second" : "first", 0) && fsync(file) == 0, "write") && result;
        // Left open: the server closes it when the next client comes.
        const int left = open((setup.mount / "file").c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        result = result && SameContent(ReadWhole(setup.server / "file"), again ? "second" : "first", "server");
        close(left);
        close(file);
        return result;
    };
    RunWithRestartableServer("client_restart", 40100, { client, client });
}

namespace {

// Chains of changes in which each needs the ones before: names used again,
// files moved in and out of directories that are themselves moved.
bool ChangeNames(const std::filesystem::path& mount)
{
    const auto rename = [&](const char* from, const char* target) { return ::rename((mount / from).c_str(), (mount / target).c_str()) == 0; };
    return Check(mkdir((mount / "a").c_str(), 0755) == 0, "mkdir a")
        && Check(CreateWith(mount / "a" / "f", "first"), "create a/f")
        && Check(rename("a", "b"), "rename a b")
        && Check(mkdir((mount / "a").c_str(), 0700) == 0, "mkdir a again")
        && Check(CreateWith(mount / "b" / "g", "second"), "create b/g")
        && Check(rename("b/g", "a/g"), "rename b/g a/g")
        && Check(CreateWith(mount / "b" / "g", "third"), "create b/g again")
        && Check(rename("b/f", "b/g"), "rename b/f over b/g")
        && Check(CreateWith(mount / "b" / "t", "temporary"), "create b/t")
        && Check(unlink((mount / "b" / "t").c_str()) == 0, "unlink b/t")
        && Check(mkdir((mount / "b" / "sub").c_str(), 0755) == 0 && rmdir((mount / "b" / "sub").c_str()) == 0, "mkdir and rmdir b/sub")
        && Check(rename("b", "a/b"), "rename b a/b")
        && Check(rename("old", "a/old"), "rename old a/old")
        && Check(chmod((mount / "a" / "g").c_str(), 0600) == 0 && truncate((mount / "a" / "g").c_str(), 3) == 0, "chmod and truncate a/g");
}

bool NamesAreChanged(const std::filesystem::path& root)
{
    struct stat status {};
    constexpr mode_t PermissionBits = 07777;
    bool result = SameContent(ReadWhole(root / "a" / "b" / "g"), "first", "a/b/g") && SameContent(ReadWhole(root / "a" / "g"), "sec", "a/g") && SameContent(ReadWhole(root / "a" / "old"), "old", "a/old");
    result = Check(stat((root / "a").c_str(), &status) == 0 && (status.st_mode & PermissionBits) == 0700, "mode of a") && result; // NOLINT(bugprone-signed-bitwise)
    result = Check(stat((root / "a" / "g").c_str(), &status) == 0 && (status.st_mode & PermissionBits) == 0600, "mode of a/g") && result; // NOLINT(bugprone-signed-bitwise)
    for (const char* gone : { "b", "old", "a/f", "a/b/f", "a/b/t", "a/b/sub" }) {
        result = Check(!std::filesystem::exists(root / gone), gone) && result;
    }
    return result;
}

// The last of them is there: the truncate.
bool MadeAllChanges(const std::filesystem::path& root)
{
    std::error_code error;
    return std::filesystem::file_size(root / "a" / "g", error) == 3 && !error;
}

// The client knows the names in the root, so that it needs no answer for them.
bool PrepareNames(const RestartSetup& setup)
{
    // Not on the server: its notification may be late.
    const bool result = Check(CreateWith(setup.mount / "old", "old") && SyncFile(setup.mount), "create old");
    // To the end: a part of a listing does not tell what is missing.
    const auto listed = std::distance(std::filesystem::directory_iterator(setup.mount), std::filesystem::directory_iterator {});
    return Check(listed == 1, "list the root") && result;
}

} // namespace

// The client has been sending again for a while: its packets reach the new
// server before that has said that it is a new one.
TEST(ServerRestartTest, LongOutage)
{
    RunWithRestartableServer("server_restart_long", 41000, {
                                                               [](RestartSetup& setup) {
                                                                   const int file = OpenNew(setup.mount / "file");
                                                                   bool result = Check(file >= 0 && fsync(file) == 0, "before");
                                                                   for (int round = 0; round < 3 && result; ++round) {
                                                                       const std::string text = Pattern(300000, 10 + static_cast<unsigned>(round));
                                                                       setup.remote.Stop();
                                                                       result = Check(WriteAll(file, text, 0), "write");
                                                                       setup.link.DropSyns(true);
                                                                       setup.remote.Start();
                                                                       std::this_thread::sleep_for(1500ms);
                                                                       setup.link.DropSyns(false);
                                                                       auto sync = std::async(std::launch::async, [&] { return fsync(file) == 0; });
                                                                       result = Check(Finishes(sync, 15s) && sync.get(), "fsync") && result && SameContent(ReadWhole(setup.server / "file"), text, "server");
                                                                   }
                                                                   close(file);
                                                                   return result;
                                                               },
                                                           });
}

// Names are changed on the client while there is no server. When it is back it
// gets all of it, in order.
TEST(ServerRestartTest, NamesAreChangedWithoutTheServer)
{
    RunWithRestartableServer("server_restart_names", 40400, {
                                                                [](RestartSetup& setup) {
                                                                    bool result = PrepareNames(setup);
                                                                    setup.remote.Stop();
                                                                    auto changes = std::async(std::launch::async, [&] { return ChangeNames(setup.mount); });
                                                                    result = Check(Finishes(changes, 10s), "no change waits for the server") && result;
                                                                    setup.remote.Start();
                                                                    result = Check(changes.get(), "changes") && result;
                                                                    result = Check(SyncFile(setup.mount), "fsync") && result;
                                                                    return NamesAreChanged(setup.server) && NamesAreChanged(setup.mount) && result;
                                                                },
                                                            });
}

// The server had made the changes, all or some of them, when it stopped, and the
// client did not hear of it.
TEST(ServerRestartTest, ChangedNamesAreNotChangedTwice)
{
    RunWithRestartableServer("server_restart_twice", 40700, {
                                                                [](RestartSetup& setup) {
                                                                    bool result = PrepareNames(setup);
                                                                    setup.link.DropAnswers(true);
                                                                    auto changes = std::async(std::launch::async, [&] { return ChangeNames(setup.mount); });
                                                                    result = Check(Finishes(changes, 10s), "no change waits for the server") && result;
                                                                    result = Check(WaitFor([&] { return MadeAllChanges(setup.server); }), "the server made them") && result;
                                                                    setup.remote.Stop();
                                                                    setup.link.DropAnswers(false);
                                                                    // Someone uses a name the client used in between.
                                                                    std::ofstream(setup.server / "b") << "not the client's";
                                                                    setup.remote.Start();
                                                                    result = Check(changes.get(), "changes") && result;
                                                                    result = Check(SyncFile(setup.mount), "fsync") && result;
                                                                    result = SameContent(ReadWhole(setup.server / "b"), "not the client's", "b") && result;
                                                                    std::filesystem::remove(setup.server / "b");
                                                                    return NamesAreChanged(setup.server) && Check(WaitFor([&] { return !std::filesystem::exists(setup.mount / "b"); }), "b is gone") && NamesAreChanged(setup.mount) && result;
                                                                },
                                                            });
}

namespace {

// What the second client finds, and then does itself.
bool FindsNamesChanged(const RestartSetup& setup)
{
    // Waits until the changes are sent.
    bool result = Check(SyncFile(setup.mount), "fsync");
    result = NamesAreChanged(setup.server) && NamesAreChanged(setup.mount) && result;
    const int file = OpenNew(setup.mount / "after");
    result = Check(file >= 0 && WriteAll(file, "after", 0) && fsync(file) == 0, "the new client works") && result;
    close(file);
    return result && SameContent(ReadWhole(setup.server / "after"), "after", "server");
}

} // namespace

// The client dies with changes it had confirmed and not sent. The next one
// sends them.
TEST(ClientCrashTest, UnsentChangesAreNotLost)
{
    const std::string text = Pattern(3000000, 7);
    RunWithRestartableServer("client_crash", 41300, {
                                                        [&](RestartSetup& setup) {
                                                            const auto& mount = setup.mount;
                                                            bool result = PrepareNames(setup);
                                                            const int old = OpenNew(mount / "old_file");
                                                            result = Check(old >= 0 && WriteAll(old, "0123456789", 0) && mkdir((mount / "sub").c_str(), 0755) == 0 && fsync(old) == 0, "before") && result;
                                                            setup.remote.Stop();
                                                            result = ChangeNames(mount) && result;
                                                            const int file = OpenNew(mount / "sub" / "new_file");
                                                            result = Check(file >= 0 && WriteAll(file, text, 0), "a new file") && result;
                                                            result = Check(rename((mount / "sub").c_str(), (mount / "sub2").c_str()) == 0 && WriteAll(file, "end", static_cast<off_t>(text.size())), "write after a rename") && result;
                                                            result = Check(WriteAll(old, "XY", 2) && ftruncate(old, 8) == 0 && fchmod(old, 0600) == 0, "the old file") && result;
                                                            setup.crash();
                                                            close(old);
                                                            close(file);
                                                            return result;
                                                        },
                                                        [&](RestartSetup& setup) {
                                                            bool result = FindsNamesChanged(setup);
                                                            result = SameContent(ReadWhole(setup.server / "sub2" / "new_file"), text + "end", "new file") && result;
                                                            result = SameContent(ReadWhole(setup.mount / "old_file"), "01XY4567", "old file") && result;
                                                            struct stat attributes {};
                                                            return Check(stat((setup.server / "old_file").c_str(), &attributes) == 0 && (attributes.st_mode & 0777U) == 0600U, "mode") && Check(!std::filesystem::exists(setup.server / "sub"), "the old name is gone") && result;
                                                        },
                                                    });
}

// The server had made the changes, but the client died before it heard of it.
TEST(ClientCrashTest, DoneChangesAreNotRepeated)
{
    RunWithRestartableServer("client_crash_done", 41600, {
                                                             [](RestartSetup& setup) {
                                                                 bool result = PrepareNames(setup);
                                                                 setup.link.DropAnswers(true);
                                                                 result = ChangeNames(setup.mount) && result;
                                                                 result = Check(WaitFor([&] { return MadeAllChanges(setup.server); }), "the server made them") && result;
                                                                 setup.crash();
                                                                 // Someone uses a name the client used in between.
                                                                 std::ofstream(setup.server / "b") << "not the client's";
                                                                 return result;
                                                             },
                                                             [](RestartSetup& setup) {
                                                                 bool result = Check(SyncFile(setup.mount), "fsync");
                                                                 result = SameContent(ReadWhole(setup.server / "b"), "not the client's", "b") && result;
                                                                 std::filesystem::remove(setup.server / "b");
                                                                 return Check(WaitFor([&] { return !std::filesystem::exists(setup.mount / "b"); }), "b is gone") && FindsNamesChanged(setup) && result;
                                                             },
                                                         });
}

// Another client was there in between.
TEST(ClientCrashTest, AnotherClientComesFirst)
{
    RunWithRestartableServer("client_crash_other", 41900, {
                                                              [](RestartSetup& setup) {
                                                                  bool result = PrepareNames(setup);
                                                                  setup.link.DropAnswers(true);
                                                                  result = ChangeNames(setup.mount) && result;
                                                                  result = Check(WaitFor([&] { return MadeAllChanges(setup.server); }), "the server made them") && result;
                                                                  setup.crash();
                                                                  return result;
                                                              },
                                                              [](RestartSetup& setup) {
                                                                  return NamesAreChanged(setup.mount);
                                                              },
                                                              FindsNamesChanged,
                                                          },
        { "first", "second", "first" });
}

// The server lost what it knew of the client. Changes that were made once
// would destroy files if they were made again, so the journal is only kept.
TEST(ClientCrashTest, TheServerDoesNotKnowTheClient)
{
    const std::filesystem::path progress = "/tmp/client_crash_forgotten_cache_server/progress";
    RunWithRestartableServer("client_crash_forgotten", 42200, {
                                                                  [&](RestartSetup& setup) {
                                                                      bool result = PrepareNames(setup);
                                                                      setup.link.DropAnswers(true);
                                                                      result = ChangeNames(setup.mount) && result;
                                                                      result = Check(WaitFor([&] { return MadeAllChanges(setup.server); }), "the server made them") && result;
                                                                      setup.crash();
                                                                      setup.remote.Stop();
                                                                      return Check(std::filesystem::remove(progress), "the server forgets") && result;
                                                                  },
                                                                  [](RestartSetup& setup) {
                                                                      const std::filesystem::directory_iterator files("/tmp/client_crash_forgotten_journal/one");
                                                                      return FindsNamesChanged(setup) && Check(std::ranges::any_of(files, [](const auto& file) { return file.path().filename() != "lock"; }), "the journal is kept");
                                                                  },
                                                              });
}

#endif // __linux__
namespace {

std::optional<std::string> GetXattr(const std::filesystem::path& path, const char* name)
{
    std::string value(XATTR_SIZE_MAX, '\0');
    const ssize_t size = getxattr(path.c_str(), name, value.data(), value.size());
    if (size < 0) {
        return std::nullopt;
    }
    value.resize(static_cast<std::size_t>(size));
    return value;
}

int SetXattr(const std::filesystem::path& path, const char* name, const std::string& value, int flags)
{
    return setxattr(path.c_str(), name, value.data(), value.size(), flags) == 0 ? 0 : errno;
}

std::set<std::string> ListXattrs(const std::filesystem::path& path)
{
    std::string names(XATTR_LIST_MAX, '\0');
    const ssize_t size = listxattr(path.c_str(), names.data(), names.size());
    std::set<std::string> result;
    for (std::size_t begin = 0; std::cmp_less(begin, size); begin = names.find('\0', begin) + 1) {
        result.emplace(&names[begin]);
    }
    return result;
}

} // namespace

TEST(XattrTest, SetGetListRemove)
{
    RunWithRestartableServer("xattr", 46300, {
                                                 [](RestartSetup& setup) {
                                                     const auto file = setup.mount / "file";
                                                     const auto onServer = setup.server / "file";
                                                     std::ofstream(onServer) << "content";
                                                     std::filesystem::create_directory(setup.server / "dir");
                                                     bool result = Check(ListXattrs(file).empty() && GetXattr(file, "user.none") == std::nullopt && errno == ENODATA, "no attributes");

                                                     result = Check(SetXattr(file, "user.a", "one", 0) == 0 && SetXattr(file, "user.empty", "", XATTR_CREATE) == 0, "set") && result;
                                                     result = Check(GetXattr(file, "user.a") == "one" && GetXattr(file, "user.empty") == "" && GetXattr(onServer, "user.a") == "one", "get") && result;
                                                     result = Check(ListXattrs(file) == std::set<std::string> { "user.a", "user.empty" }, "list") && result;
                                                     result = Check(SetXattr(file, "user.a", "x", XATTR_CREATE) == EEXIST && SetXattr(file, "user.b", "x", XATTR_REPLACE) == ENODATA, "flags") && result;
                                                     result = Check(SetXattr(file, "user.a", "two", XATTR_REPLACE) == 0 && GetXattr(file, "user.a") == "two", "replace") && result;

                                                     result = Check(removexattr(file.c_str(), "user.a") == 0 && !GetXattr(onServer, "user.a"), "remove") && result;
                                                     result = Check(removexattr(file.c_str(), "user.a") == -1 && errno == ENODATA, "remove again") && result;
                                                     result = Check(SetXattr(setup.mount / "dir", "user.d", "dir", 0) == 0 && GetXattr(setup.server / "dir", "user.d") == "dir", "directory") && result;
                                                     result = Check(SetXattr(setup.mount, "user.r", "root", 0) == 0 && GetXattr(setup.mount, "user.r") == "root", "root") && result;

                                                     // The kernel would not enforce them.
                                                     result = Check(!GetXattr(file, "security.snp") && errno == EOPNOTSUPP, "security") && result;
                                                     result = Check(!GetXattr(file, "system.posix_acl_access") && errno == EOPNOTSUPP, "ACL") && result;
                                                     return SameContent(ReadWhole(file), "content", "content") && result;
                                                 },
                                             });
}

// The application asks for the size first, or guesses it.
TEST(XattrTest, Sizes)
{
    RunWithRestartableServer("xattr_sizes", 47500, {
                                                       [](RestartSetup& setup) {
                                                           const auto file = setup.mount / "file";
                                                           const auto onServer = setup.server / "file";
                                                           std::ofstream(onServer) << "content";
                                                           bool result = Check(SetXattr(file, "user.a", "two", 0) == 0 && SetXattr(file, "user.empty", "", 0) == 0, "set");
                                                           result = Check(getxattr(file.c_str(), "user.a", nullptr, 0) == 3, "size of the value") && result;
                                                           std::array<char, 2> small {};
                                                           result = Check(getxattr(file.c_str(), "user.a", small.data(), small.size()) == -1 && errno == ERANGE, "small buffer") && result;
                                                           result = Check(listxattr(file.c_str(), nullptr, 0) == 18, "size of the list") && result;
                                                           result = Check(listxattr(file.c_str(), small.data(), small.size()) == -1 && errno == ERANGE, "small buffer for the list") && result;

                                                           // Many packets both ways. How much fits depends on the server's disk.
                                                           const std::string large = Pattern(XATTR_SIZE_MAX, 4);
                                                           const int stored = SetXattr(onServer, "user.large", large, 0);
                                                           result = Check(SetXattr(file, "user.large", large, 0) == stored, "large value") && result;
                                                           result = Check(stored != 0 || (GetXattr(onServer, "user.large") == large && GetXattr(file, "user.large") == large), "large value again") && result;
                                                           return result;
                                                       },
                                                   });
}

// The file may exist only on the client yet, or have no name any more.
TEST(XattrTest, NewAndUnlinkedFile)
{
    RunWithRestartableServer("xattr_new", 46600, {
                                                     [](RestartSetup& setup) {
                                                         const auto path = setup.mount / "file";
                                                         const int file = OpenNew(path);
                                                         bool result = Check(file >= 0 && WriteAll(file, "content", 0) && fsetxattr(file, "user.a", "one", 3, 0) == 0, "new file");
                                                         result = Check(GetXattr(setup.server / "file", "user.a") == "one", "on the server") && result;

                                                         struct stat before {};
                                                         struct stat after {};
                                                         result = Check(stat(path.c_str(), &before) == 0, "stat") && result;
                                                         std::this_thread::sleep_for(20ms);
                                                         result = Check(fsetxattr(file, "user.b", "two", 3, 0) == 0 && stat(path.c_str(), &after) == 0, "stat again") && result;
                                                         result = Check(std::tie(after.st_ctim.tv_sec, after.st_ctim.tv_nsec) > std::tie(before.st_ctim.tv_sec, before.st_ctim.tv_nsec), "the ctime changes") && result;

                                                         result = Check(unlink(path.c_str()) == 0 && fsetxattr(file, "user.a", "gone", 4, 0) == 0, "unlinked file") && result;
                                                         std::array<char, 10> value {};
                                                         result = Check(fgetxattr(file, "user.a", value.data(), value.size()) == 4 && std::string(value.data()) == "gone", "get") && result;
                                                         close(file);
                                                         return result;
                                                     },
                                                 });
}

// After a listing the client answers itself for files without attributes.
TEST(XattrTest, SetByOthersAfterAListing)
{
    RunWithRestartableServer("xattr_listed", 47200, {
                                                        [](RestartSetup& setup) {
                                                            std::ofstream(setup.server / "plain") << "x";
                                                            std::ofstream(setup.server / "tagged") << "x";
                                                            bool result = Check(SetXattr(setup.server / "tagged", "user.a", "one", 0) == 0, "before");
                                                            const auto files = std::distance(std::filesystem::directory_iterator(setup.mount), std::filesystem::directory_iterator());
                                                            result = Check(files == 2, "the listing") && result;
                                                            result = Check(ListXattrs(setup.mount / "plain").empty() && GetXattr(setup.mount / "tagged", "user.a") == "one", "after the listing") && result;
                                                            result = Check(SetXattr(setup.server / "plain", "user.b", "two", 0) == 0, "set on the server") && result;
                                                            return Check(WaitFor([&] { return GetXattr(setup.mount / "plain", "user.b") == "two"; }), "the client notices") && result;
                                                        },
                                                    });
}

// The server did it, but the answer was lost.
TEST(XattrTest, WhatWasDoneIsNotDoneTwice)
{
    RunWithRestartableServer("xattr_done", 46900, {
                                                      [](RestartSetup& setup) {
                                                          const auto one = setup.mount / "one";
                                                          const auto two = setup.mount / "two";
                                                          std::ofstream(setup.server / "one") << "x";
                                                          std::ofstream(setup.server / "two") << "x";
                                                          bool result = Check(SetXattr(two, "user.old", "old", 0) == 0, "before");
                                                          // The notifications about the new files make the kernel look them up again,
                                                          // and the answer to that would be lost.
                                                          std::this_thread::sleep_for(500ms);
                                                          result = Check(!GetXattr(one, "user.new") && GetXattr(two, "user.old") == "old", "the names are known") && result;
                                                          setup.link.DropAnswers(true);
                                                          auto set = std::async(std::launch::async, [&] { return SetXattr(one, "user.new", "new", XATTR_CREATE); });
                                                          auto removed = std::async(std::launch::async, [&] { return removexattr(two.c_str(), "user.old"); });
                                                          result = Check(WaitFor([&] { return GetXattr(setup.server / "one", "user.new") && !GetXattr(setup.server / "two", "user.old"); }), "the server did it") && result;
                                                          setup.remote.Stop();
                                                          setup.link.DropAnswers(false);
                                                          setup.remote.Start();
                                                          result = Check(Finishes(set, 20s) && set.get() == 0, "set") && result;
                                                          result = Check(Finishes(removed, 20s) && removed.get() == 0, "remove") && result;
                                                          return Check(GetXattr(one, "user.new") == "new", "get") && result;
                                                      },
                                                  });
}

namespace {

std::string LinkTarget(const std::filesystem::path& path)
{
    std::error_code error;
    const auto target = std::filesystem::read_symlink(path, error);
    return error ? "error " + std::to_string(error.value()) : target.native();
}

} // namespace

TEST(SymlinkTest, CreateReadRemove) // NOLINT(readability-function-cognitive-complexity)
{
    RunWithRestartableServer("symlink", 48100, {
                                                   [](RestartSetup& setup) { // NOLINT(readability-function-cognitive-complexity)
                                                       const auto& mount = setup.mount;
                                                       const auto& server = setup.server;
                                                       std::filesystem::create_directory(server / "dir");
                                                       std::ofstream(server / "dir" / "file") << "content";
                                                       bool result = Check(symlink("dir/file", (mount / "link").c_str()) == 0, "symlink");
                                                       result = Check(symlink("dir", (mount / "way").c_str()) == 0, "to a directory") && result;
                                                       result = Check(symlink("nowhere", (mount / "broken").c_str()) == 0, "to nothing") && result;
                                                       result = Check(symlink("x", (mount / "link").c_str()) == -1 && errno == EEXIST, "the name is taken") && result;

                                                       struct stat status {};
                                                       result = Check(lstat((mount / "link").c_str(), &status) == 0 && S_ISLNK(status.st_mode) && status.st_size == 8, "lstat") && result; // NOLINT(bugprone-signed-bitwise)
                                                       result = Check(LinkTarget(mount / "link") == "dir/file" && LinkTarget(mount / "broken") == "nowhere", "readlink") && result;
                                                       result = Check(ReadWhole(mount / "link") == "content" && ReadWhole(mount / "way" / "file") == "content", "read through the links") && result;
                                                       result = Check(stat((mount / "broken").c_str(), &status) == -1 && errno == ENOENT, "a broken link") && result;
                                                       result = Check(WaitFor([&] { return LinkTarget(server / "link") == "dir/file" && LinkTarget(server / "broken") == "nowhere"; }), "on the server") && result;

                                                       // The times and the owner are the link's own.
                                                       struct stat before {};
                                                       result = Check(stat((server / "dir" / "file").c_str(), &before) == 0, "the target before") && result;
                                                       const std::array<timespec, 2> times { timespec { .tv_sec = 1000, .tv_nsec = 0 }, timespec { .tv_sec = 2000, .tv_nsec = 0 } };
                                                       result = Check(utimensat(AT_FDCWD, (mount / "link").c_str(), times.data(), AT_SYMLINK_NOFOLLOW) == 0, "utimensat") && result;
                                                       result = Check(WaitFor([&] { return lstat((server / "link").c_str(), &status) == 0 && status.st_mtim.tv_sec == 2000; }), "the times of the link") && result;
                                                       result = Check(stat((server / "dir" / "file").c_str(), &status) == 0 && status.st_mtim.tv_sec == before.st_mtim.tv_sec && status.st_mode == before.st_mode, "not of the target") && result;

                                                       result = Check(rename((mount / "broken").c_str(), (mount / "link").c_str()) == 0 && LinkTarget(mount / "link") == "nowhere", "rename over a link") && result;
                                                       result = Check(unlink((mount / "way").c_str()) == 0, "unlink") && result;
                                                       result = Check(WaitFor([&] { return LinkTarget(server / "link") == "nowhere" && !std::filesystem::is_symlink(server / "way"); }), "the server has that") && result;
                                                       return Check(std::filesystem::exists(server / "dir" / "file"), "the target stays") && result;
                                                   },
                                               });
}

// Regression: the server followed the links in the export. A link was shown as
// its target, also one outside of the export, and a broken one not at all.
TEST(SymlinkTest, LinksOfTheServerAreNotFollowed)
{
    const std::filesystem::path outside = "/tmp/symlink_outside";
    std::ofstream(outside) << "secret";
    RunWithRestartableServer("symlink_server", 48400, {
                                                          [&](RestartSetup& setup) {
                                                              const auto& mount = setup.mount;
                                                              std::filesystem::create_symlink(outside, setup.server / "out");
                                                              std::filesystem::create_symlink("nowhere", setup.server / "broken");
                                                              std::filesystem::create_directory(setup.server / "dir");
                                                              std::filesystem::create_symlink("..", setup.server / "dir" / "up");
                                                              std::set<std::string> links;
                                                              for (const auto& entry : std::filesystem::directory_iterator(mount)) {
                                                                  if (entry.is_symlink()) {
                                                                      links.insert(entry.path().filename());
                                                                  }
                                                              }
                                                              bool result = Check(links == std::set<std::string> { "broken", "out" }, "the listing");
                                                              result = Check(LinkTarget(mount / "out") == outside && LinkTarget(mount / "dir" / "up") == "..", "readlink") && result;

                                                              // Another link takes the name.
                                                              std::filesystem::create_symlink("elsewhere", setup.server / "new");
                                                              std::filesystem::rename(setup.server / "new", setup.server / "broken");
                                                              return Check(WaitFor([&] { return LinkTarget(mount / "broken") == "elsewhere"; }), "the client notices") && result;
                                                          },
                                                      });
    std::filesystem::remove(outside);
}

// Made while the server is away; and known ones need no server.
TEST(SymlinkTest, WithoutTheServer)
{
    RunWithRestartableServer("symlink_away", 48700, {
                                                        [](RestartSetup& setup) {
                                                            const auto& mount = setup.mount;
                                                            const auto known = [&] { return LinkTarget(mount / "known") == "target"; };
                                                            std::filesystem::create_symlink("target", setup.server / "known");
                                                            // The notifications about it are over then.
                                                            std::this_thread::sleep_for(500ms);
                                                            bool result = Check(known() && !std::filesystem::exists(mount / "new"), "before");
                                                            setup.remote.Stop();
                                                            auto made = std::async(std::launch::async, [&] { return symlink("dir/none", (mount / "new").c_str()) == 0 && LinkTarget(mount / "new") == "dir/none"; });
                                                            result = Check(Finishes(made, 5s) && made.get(), "symlink") && result;
                                                            auto read = std::async(std::launch::async, known);
                                                            result = Check(Finishes(read, 5s) && read.get(), "readlink") && result;
                                                            setup.remote.Start();
                                                            result = Check(WaitFor([&] { return LinkTarget(setup.server / "new") == "dir/none"; }), "the server gets it") && result;
                                                            return Check(known() && LinkTarget(mount / "new") == "dir/none", "after the restart") && result;
                                                        },
                                                    });
}

namespace {

struct stat StatusOf(const std::filesystem::path& path)
{
    struct stat status {};
    if (lstat(path.c_str(), &status) != 0) {
        status = {};
    }
    return status;
}

bool Link(const std::filesystem::path& file, const std::filesystem::path& newName)
{
    return link(file.c_str(), newName.c_str()) == 0;
}

// `count` names, all of the same file.
bool AreLinked(const std::filesystem::path& first, const std::filesystem::path& second, nlink_t count)
{
    const auto one = StatusOf(first);
    const auto other = StatusOf(second);
    return one.st_ino != 0 && one.st_ino == other.st_ino && one.st_nlink == count && other.st_nlink == count;
}

// A file that is written under a temporary name: the usual reason for a link.
// Returns the file, still open.
int WriteAndPutInPlace(const std::filesystem::path& mount)
{
    const int file = OpenNew(mount / "temporary");
    const bool done = file >= 0 && WriteAll(file, "0123", 0) && Link(mount / "temporary", mount / "final") && unlink((mount / "temporary").c_str()) == 0;
    return Check(done, "link and unlink") ? file : -1;
}

} // namespace

TEST(HardLinkTest, NamesShareTheFile) // NOLINT(readability-function-cognitive-complexity)
{
    RunWithRestartableServer("hardlink", 49000, {
                                                    [](RestartSetup& setup) { // NOLINT(readability-function-cognitive-complexity)
                                                        const auto& mount = setup.mount;
                                                        const auto& server = setup.server;
                                                        const int file = OpenNew(mount / "a");
                                                        bool result = Check(file >= 0 && mkdir((mount / "dir").c_str(), 0755) == 0 && Link(mount / "a", mount / "dir" / "b"), "link");
                                                        result = Check(AreLinked(mount / "a", mount / "dir" / "b", 2), "two names") && result;
                                                        result = Check(!Link(mount / "a", mount / "dir" / "b") && errno == EEXIST, "the name is taken") && result;
                                                        result = Check(WriteAll(file, "written by one", 0), "write") && result;
                                                        result = SameContent(ReadWhole(mount / "dir" / "b"), "written by one", "read by the other") && result;
                                                        result = Check(WaitFor([&] { return AreLinked(server / "a", server / "dir" / "b", 2) && ReadWhole(server / "dir" / "b") == "written by one"; }), "the server") && result;

                                                        // Each name goes its own way.
                                                        result = Check(rename((mount / "dir" / "b").c_str(), (mount / "c").c_str()) == 0 && AreLinked(mount / "a", mount / "c", 2), "rename of one") && result;
                                                        result = Check(unlink((mount / "a").c_str()) == 0 && StatusOf(mount / "c").st_nlink == 1 && StatusOf(mount / "a").st_ino == 0, "unlink of the first") && result;
                                                        result = Check(WriteAll(file, "WRITTEN", 0) && close(file) == 0, "write to the open file") && result;
                                                        result = SameContent(ReadWhole(mount / "c"), "WRITTEN by one", "what is left") && result;
                                                        result = Check(chmod((mount / "c").c_str(), 0600) == 0, "chmod") && result;
                                                        result = Check(WaitFor([&] { return ReadWhole(server / "c") == "WRITTEN by one" && (StatusOf(server / "c").st_mode & 0777U) == 0600U; }), "the server follows") && result;
                                                        return Check(StatusOf(server / "a").st_ino == 0 && StatusOf(server / "dir" / "b").st_ino == 0, "only one is left") && result;
                                                    },
                                                });
}

TEST(HardLinkTest, LinksOfTheServer)
{
    RunWithRestartableServer("hardlink_server", 49300, {
                                                           [](RestartSetup& setup) {
                                                               const auto& mount = setup.mount;
                                                               const auto& server = setup.server;
                                                               std::ofstream(server / "a") << "content";
                                                               bool result = Check(Link(server / "a", server / "b"), "before");
                                                               for (const auto& entry : std::filesystem::directory_iterator(mount)) {
                                                                   result = Check(StatusOf(entry.path()).st_nlink == 2, "the listing") && result;
                                                               }
                                                               result = Check(AreLinked(mount / "a", mount / "b", 2), "found") && result;
                                                               // One more, for a file the client knows.
                                                               result = Check(Link(server / "a", server / "c"), "another") && result;
                                                               result = Check(WaitFor([&] { return AreLinked(mount / "a", mount / "c", 3); }), "the client notices") && result;
                                                               const int file = open((mount / "c").c_str(), O_WRONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
                                                               result = Check(file >= 0 && WriteAll(file, "CON", 0) && close(file) == 0, "write") && result;
                                                               result = SameContent(ReadWhole(mount / "b"), "CONtent", "by another name") && result;

                                                               // Someone puts another file at one of the names.
                                                               std::ofstream(server / "new") << "other";
                                                               std::filesystem::rename(server / "new", server / "b");
                                                               result = Check(WaitFor([&] { return ReadWhole(mount / "b") == "other" && StatusOf(mount / "a").st_nlink == 2; }), "a name is another file's") && result;
                                                               return SameContent(ReadWhole(mount / "a"), "CONtent", "the rest stays") && result;
                                                           },
                                                       });
}

TEST(HardLinkTest, WithoutTheServer)
{
    RunWithRestartableServer("hardlink_away", 49600, {
                                                         [](RestartSetup& setup) {
                                                             const auto& mount = setup.mount;
                                                             // The client knows the directory from now on.
                                                             bool result = Check(StatusOf(mount / "temporary").st_ino == 0 && StatusOf(mount / "final").st_ino == 0 && SyncFile(mount), "before");
                                                             setup.remote.Stop();
                                                             auto work = std::async(std::launch::async, [&] { return WriteAndPutInPlace(mount); });
                                                             result = Check(Finishes(work, 5s), "nothing waits") && result;
                                                             setup.remote.Start();
                                                             const int file = work.get();
                                                             result = Check(WriteAll(file, "45", 4) && fsync(file) == 0 && close(file) == 0, "after the restart") && result;
                                                             result = SameContent(ReadWhole(setup.server / "final"), "012345", "the server") && result;
                                                             return Check(StatusOf(setup.server / "temporary").st_ino == 0 && StatusOf(mount / "final").st_nlink == 1, "one name") && result;
                                                         },
                                                     });
}

// The server made the link and removed the old name, and was started anew
// before the client heard of it: the file is there under the new name only.
TEST(HardLinkTest, DoneBeforeTheRestart)
{
    RunWithRestartableServer("hardlink_done", 49900, {
                                                         [](RestartSetup& setup) {
                                                             const auto& mount = setup.mount;
                                                             const int before = OpenNew(mount / "temporary");
                                                             bool result = Check(before >= 0 && fsync(before) == 0 && StatusOf(mount / "final").st_ino == 0, "before");
                                                             setup.link.DropAnswers(true);
                                                             result = Check(Link(mount / "temporary", mount / "final") && unlink((mount / "temporary").c_str()) == 0, "link and unlink") && result;
                                                             result = Check(WaitFor([&] { return StatusOf(setup.server / "final").st_nlink == 1 && StatusOf(setup.server / "temporary").st_ino == 0; }), "the server did it") && result;
                                                             setup.remote.Stop();
                                                             result = Check(WriteAll(before, "late", 0), "write") && result;
                                                             setup.link.DropAnswers(false);
                                                             setup.remote.Start();
                                                             result = Check(fsync(before) == 0 && close(before) == 0, "fsync") && result;
                                                             return SameContent(ReadWhole(setup.server / "final"), "late", "the server") && result;
                                                         },
                                                     });
}

// The same for a client that dies: the next one sends what is left.
TEST(HardLinkTest, ClientCrash)
{
    const auto isThere = [](RestartSetup& setup) {
        bool result = Check(SyncFile(setup.mount), "fsync");
        result = SameContent(ReadWhole(setup.server / "final"), "0123late", "the server") && result;
        return Check(StatusOf(setup.server / "temporary").st_ino == 0 && StatusOf(setup.mount / "final").st_nlink == 1, "one name") && result;
    };
    RunWithRestartableServer("hardlink_crash", 50200, {
                                                          [](RestartSetup& setup) {
                                                              bool result = Check(StatusOf(setup.mount / "temporary").st_ino == 0 && StatusOf(setup.mount / "final").st_ino == 0 && SyncFile(setup.mount), "before");
                                                              setup.remote.Stop();
                                                              const int file = WriteAndPutInPlace(setup.mount);
                                                              result = Check(WriteAll(file, "late", 4), "write") && result;
                                                              setup.crash();
                                                              close(file);
                                                              return result;
                                                          },
                                                          isThere,
                                                      });
}

TEST(HardLinkTest, ClientCrashAfterTheServerDidIt)
{
    RunWithRestartableServer("hardlink_crash_done", 50500, {
                                                               [](RestartSetup& setup) {
                                                                   const auto& mount = setup.mount;
                                                                   const int file = OpenNew(mount / "temporary");
                                                                   bool result = Check(file >= 0 && fsync(file) == 0 && StatusOf(mount / "final").st_ino == 0, "before");
                                                                   setup.link.DropAnswers(true);
                                                                   result = Check(WriteAll(file, "0123", 0) && Link(mount / "temporary", mount / "final") && unlink((mount / "temporary").c_str()) == 0, "link and unlink") && result;
                                                                   result = Check(WaitFor([&] { return ReadWhole(setup.server / "final") == "0123" && StatusOf(setup.server / "temporary").st_ino == 0; }), "the server did it") && result;
                                                                   setup.remote.Stop();
                                                                   result = Check(WriteAll(file, "late", 4), "write") && result;
                                                                   setup.crash();
                                                                   close(file);
                                                                   return result;
                                                               },
                                                               [](RestartSetup& setup) {
                                                                   return Check(SyncFile(setup.mount), "fsync") && SameContent(ReadWhole(setup.server / "final"), "0123late", "the server");
                                                               },
                                                           });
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
                                                             bool result = Check(mknod((mount / "own").c_str(), S_IFBLK | 0600, device) == 0 && mknod((setup.server / "other").c_str(), S_IFCHR | 0600, device) == 0, "mknod"); // NOLINT(bugprone-signed-bitwise)
                                                             result = Check(StatusOf(setup.server / "own").st_rdev == device, "on the server") && result;
                                                             result = Check(StatusOf(mount / "own").st_rdev == device && StatusOf(mount / "other").st_rdev == device, "in the entry") && result;
                                                             // The server is asked for the attributes, then the client has them.
                                                             result = Check(chmod((mount / "own").c_str(), 0640) == 0 && StatusOf(mount / "own").st_rdev == device, "after chmod") && result;
                                                             std::this_thread::sleep_for(1500ms);
                                                             return Check(StatusOf(mount / "own").st_rdev == device && StatusOf(mount / "other").st_rdev == device, "asked again") && result;
                                                         },
                                                     });
}

namespace {

ssize_t CopyRange(int from, off_t fromOffset, int target, off_t targetOffset, std::size_t length)
{
    return copy_file_range(from, &fromOffset, target, &targetOffset, length, 0);
}

int OpenRead(const std::filesystem::path& path)
{
    return open(path.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
}

} // namespace

// The server makes the copy: the kernel of the client would not stop at MaxLength.
TEST(CopyRangeTest, TheServerCopies)
{
    RunWithRestartableServer("copy_range", 51700, {
                                                      [](RestartSetup& setup) {
                                                          constexpr std::size_t Max = 64UL * 1024 * 1024;
                                                          constexpr std::size_t Size = Max + 10;
                                                          std::ofstream(setup.server / "source") << "head";
                                                          std::filesystem::resize_file(setup.server / "source", Size - 4);
                                                          std::ofstream(setup.server / "source", std::ios::app) << "tail";
                                                          const int source = OpenRead(setup.mount / "source");
                                                          const int target = OpenNew(setup.mount / "target");
                                                          bool result = Check(source >= 0 && target >= 0, "open");
                                                          result = Check(CopyRange(source, 0, target, 0, Size) == static_cast<ssize_t>(Max), "the first part") && result;
                                                          result = Check(CopyRange(source, Max, target, Max, Size) == 10, "the rest") && result;
                                                          result = Check(CopyRange(source, Size, target, Size, 10) == 0, "nothing past the end") && result;
                                                          result = Check(std::cmp_equal(StatusOf(setup.mount / "target").st_size, Size) && std::cmp_equal(StatusOf(setup.server / "target").st_size, Size), "the size") && result;
                                                          std::string text(4, ' ');
                                                          result = Check(pread(target, text.data(), 4, 0) == 4 && text == "head", "the head") && result;
                                                          result = Check(pread(target, text.data(), 4, Size - 4) == 4 && text == "tail", "the tail") && result;
                                                          close(source);
                                                          close(target);
                                                          return result;
                                                      },
                                                  });
}

// Both files have writes the server does not know of, and the client has read
// the bytes that are replaced.
TEST(CopyRangeTest, KeepsTheOrderWithWrites)
{
    RunWithRestartableServer("copy_range_order", 52000, {
                                                            [](RestartSetup& setup) {
                                                                bool result = true;
                                                                for (int i = 0; i < 20; ++i) {
                                                                    const std::string name = std::to_string(i);
                                                                    const int source = OpenNew(setup.mount / ("source" + name));
                                                                    const int target = OpenNew(setup.mount / ("target" + name));
                                                                    result = Check(WriteAll(source, "0123456789", 0) && WriteAll(target, "abcdefghij", 0), "write") && result;
                                                                    std::string text(10, ' ');
                                                                    result = Check(pread(target, text.data(), 10, 0) == 10 && text == "abcdefghij", "read before") && result;
                                                                    result = Check(CopyRange(source, 2, target, 4, 3) == 3, "copy") && result;
                                                                    result = Check(pread(target, text.data(), 10, 0) == 10, "read after") && SameContent(text, "abcd234hij", "the client") && result;
                                                                    // Not in the copy.
                                                                    result = Check(WriteAll(source, "XXXXXXXXXX", 0) && WriteAll(target, "Z", 5), "write again") && result;
                                                                    result = Check(CopyRange(target, 0, target, 10, 4) == 4, "in one file") && result;
                                                                    result = Check(fsync(target) == 0 && fsync(source) == 0, "fsync") && result;
                                                                    result = SameContent(ReadWhole(setup.server / ("target" + name)), "abcd2Z4hijabcd", "the server") && result;
                                                                    result = SameContent(ReadWhole(setup.mount / ("target" + name)), "abcd2Z4hijabcd", "the client again") && result;
                                                                    close(source);
                                                                    close(target);
                                                                }
                                                                return result;
                                                            },
                                                        });
}

// The server copied, but the answer with the number of bytes was lost.
TEST(CopyRangeTest, AnswerLostInARestart)
{
    RunWithRestartableServer("copy_range_lost", 52300, {
                                                           [](RestartSetup& setup) {
                                                               const int source = OpenNew(setup.mount / "source");
                                                               const int target = OpenNew(setup.mount / "target");
                                                               bool result = Check(source >= 0 && target >= 0 && WriteAll(source, "0123456789", 0) && fsync(source) == 0 && fsync(target) == 0, "before");
                                                               setup.link.DropAnswers(true);
                                                               auto copy = std::async(std::launch::async, [&] { return CopyRange(source, 0, target, 0, 10); });
                                                               result = Check(WaitFor([&] { return StatusOf(setup.server / "target").st_size == 10; }), "the server did it") && result;
                                                               setup.remote.Stop();
                                                               setup.link.DropAnswers(false);
                                                               setup.remote.Start();
                                                               result = Check(Finishes(copy, 20s) && copy.get() == 10, "copy") && result;
                                                               result = Check(fsync(target) == 0, "fsync") && result;
                                                               result = SameContent(ReadWhole(setup.server / "target"), "0123456789", "the server") && result;
                                                               close(source);
                                                               close(target);
                                                               return result;
                                                           },
                                                       });
}
