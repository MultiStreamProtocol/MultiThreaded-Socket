#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <filesystem>
#include <format>
#include <fstream>
#include <iostream>
#include <memory>
#include <new>
#include <optional>
#include <random>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "ClientMessageTypeReadJob.hpp"
#include "ClientTaskScheduler.hpp"
#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "FileHelpers.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "MountHelpers.hpp"
#include "TestPacketBuffers.hpp"
#include "TestPacketSize.hpp"
#include "TestTime.hpp"
#include "jprocess.hpp"

using namespace std::chrono_literals;
using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::ConnectionAddr;
using FastTransport::Protocol::FastTransportContext;
using FastTransport::Protocol::IConnection;
using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::ClientMessageTypeReadJob;
using FastTransport::TaskQueue::ClientTaskScheduler;
using FastTransport::TaskQueue::RemoteFileSystem;
using FastTransport::Test::AbortAllFuseConnections;
using FastTransport::Test::CreateTestFileAt;
using FastTransport::Test::FuseBlockSize;
using FastTransport::Test::LazyUnmountAt;
using FastTransport::Test::PrepareTestDirectories;
using FastTransport::Test::RunServer;
using FastTransport::Test::UnmountAt;

// GCC defines the macros, Clang has the features.
#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
#define SNP_UNDER_SANITIZER
#elifdef __has_feature
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
#define SNP_UNDER_SANITIZER
#endif
#endif

namespace {

#ifdef SNP_UNDER_SANITIZER
constexpr bool UnderSanitizer = true;
#else
constexpr bool UnderSanitizer = false;
#endif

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
// A sanitizer makes the reads many times slower: the files are a quarter of that
// then. Each is still several times what the cache keeps in memory
// (CacheIndex::DefaultMemory) and ends in a partial block.
constexpr const char* TestTreeRoot = "/tmp/rfs_test_tree";
constexpr size_t TreeSizeDivisor = UnderSanitizer ? 4 : 1;
constexpr size_t FileASize = 600ULL * 1024 * 1024 / TreeSizeDivisor;
constexpr size_t FileBSize = 300ULL * 1024 * 1024 / TreeSizeDivisor;
constexpr size_t FileRootSize = 300ULL * 1024 * 1024 / TreeSizeDivisor;
constexpr int ListIterations = 10;
constexpr int ReadIterations = 5;

// The children of the multi-process test count as hung when none of them got
// further for this long. Not scaled: even a slow machine reads a chunk in that time.
constexpr std::chrono::seconds StallLimit = 60s;

// How long they may take in all. Not scaled under a sanitizer: the rest of the
// tests must fit into the 30 minutes of the CI job too.
std::chrono::steady_clock::duration ParallelReadCap()
{
    return UnderSanitizer ? 600s : FastTransport::Test::TimeLimit(300s);
}

// What the children of the multi-process test have done so far. They are
// processes, so the counters are in memory shared with them.
class SharedProgress {
public:
    SharedProgress()
        : _counters(Map())
    {
    }
    SharedProgress(const SharedProgress&) = delete;
    SharedProgress(SharedProgress&&) = delete;
    SharedProgress& operator=(const SharedProgress&) = delete;
    SharedProgress& operator=(SharedProgress&&) = delete;
    ~SharedProgress() { munmap(_counters, sizeof(Counters)); }

    void AddBytes(uint64_t bytes) noexcept { _counters->bytes.fetch_add(bytes, std::memory_order_relaxed); }
    void AddListing() noexcept { _counters->listings.fetch_add(1, std::memory_order_relaxed); }
    [[nodiscard]] uint64_t GetBytes() const noexcept { return _counters->bytes.load(std::memory_order_relaxed); }
    [[nodiscard]] uint64_t GetListings() const noexcept { return _counters->listings.load(std::memory_order_relaxed); }

private:
    struct alignas(16) Counters {
        std::atomic<uint64_t> bytes { 0 };
        std::atomic<uint64_t> listings { 0 };
    };
    static_assert(std::atomic<uint64_t>::is_always_lock_free);

    static Counters* Map()
    {
        void* memory = mmap(nullptr, sizeof(Counters), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0); // NOLINT(misc-const-correctness,bugprone-signed-bitwise)
        if (memory == MAP_FAILED) {
            throw std::runtime_error("mmap of the shared progress failed");
        }
        return new (memory) Counters; // NOLINT(cppcoreguidelines-owning-memory)
    }

    Counters* _counters;
};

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

void CreateTestTree()
{
    std::filesystem::remove_all(TestTreeRoot);
    std::filesystem::create_directories(TestTreeRoot);
    CreateTestFileAt(std::filesystem::path(TestTreeRoot) / "subdir_a" / "file_a.bin", FileASize, 0);
    CreateTestFileAt(std::filesystem::path(TestTreeRoot) / "subdir_b" / "file_b.bin", FileBSize, 42);
    CreateTestFileAt(std::filesystem::path(TestTreeRoot) / "file_root.bin", FileRootSize, 99);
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

bool CompareFiles(const std::string& path1, const std::string& path2, size_t totalSize,
    SharedProgress& progress, jprocess::stop_token stop)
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
        progress.AddBytes(static_cast<uint64_t>(toRead));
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

bool ListDirectoriesLoop(const std::string& root, SharedProgress& progress, jprocess::stop_token stop)
{
    for (int iteration = 0; iteration < ListIterations; ++iteration) {
        if (stop.stop_requested()) {
            std::cerr << "[test] listProcess stopped at iteration " << iteration << "\n";
            return false;
        }
        if (!ListDirectoriesIterative(root)) {
            std::cerr << "[test] listProcess failed at iteration " << iteration << "\n";
            return false;
        }
        progress.AddListing();
    }
    std::cerr << "[test] listProcess completed " << ListIterations << " iterations\n";
    return true;
}

bool ReadFileComparisonLoop(const std::string& orig, const std::string& mnt,
    size_t size, const char* name, SharedProgress& progress, jprocess::stop_token stop)
{
    for (int iteration = 0; iteration < ReadIterations; ++iteration) {
        if (stop.stop_requested()) {
            std::cerr << "[test] " << name << " stopped at iteration " << iteration << "\n";
            return false;
        }
        if (!CompareFiles(orig, mnt, size, progress, stop)) {
            std::cerr << "[test] " << name << " comparison failed at iteration " << iteration << "\n";
            return false;
        }
    }
    std::cerr << "[test] " << name << " completed " << ReadIterations << " iterations\n";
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
        FastTransportContext dst(ConnectionAddr("127.0.0.1", ClientPort), FastTransport::Test::PayloadSize());
        const IConnection::Ptr dstConnection = dst.Connect(ConnectionAddr("127.0.0.1", ServerPort));
        dstConnection->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::RecvBufferCount()));
        dstConnection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::SendBufferCount()));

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
        FastTransportContext dst(ConnectionAddr("127.0.0.1", ClientPort2), FastTransport::Test::PayloadSize());
        const IConnection::Ptr dstConnection = dst.Connect(ConnectionAddr("127.0.0.1", ServerPort2));
        dstConnection->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::RecvBufferCount()));
        dstConnection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::SendBufferCount()));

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

    SharedProgress progress;
    std::string waitReport = "the children were not waited for"; // Written by clientThread, read after its join.
    std::atomic<bool> testResult { false };
    std::stop_source stopSource;

    std::jthread serverThread([](std::stop_token stop) {
        RunServer(stop, ServerPort3, TestTreeRoot, CacheDir3);
    });

    std::this_thread::sleep_for(10ms);

    std::jthread clientThread([&testResult, &stopSource, &progress, &waitReport](std::stop_token stop) {
        FastTransportContext dst(ConnectionAddr("127.0.0.1", ClientPort3), FastTransport::Test::PayloadSize());
        const IConnection::Ptr dstConnection = dst.Connect(ConnectionAddr("127.0.0.1", ServerPort3));
        dstConnection->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::RecvBufferCount()));
        dstConnection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::SendBufferCount()));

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
        jprocess procList([&mntRoot, &progress](jprocess::stop_token stop) -> bool {
            return ListDirectoriesLoop(mntRoot, progress, stop);
        });
        jprocess procFileA([&origA, &mntA, &progress](jprocess::stop_token stop) -> bool {
            return ReadFileComparisonLoop(origA, mntA, FileASize, "file_a.bin", progress, stop);
        });
        jprocess procFileB([&origB, &mntB, &progress](jprocess::stop_token stop) -> bool {
            return ReadFileComparisonLoop(origB, mntB, FileBSize, "file_b.bin", progress, stop);
        });
        jprocess procRoot([&origRootFile, &mntRootFile, &progress](jprocess::stop_token stop) -> bool {
            return ReadFileComparisonLoop(origRootFile, mntRootFile, FileRootSize, "file_root.bin", progress, stop);
        });

        std::cerr << "[shutdown] child pids: procList=" << procList.pid()
                  << " procFileA=" << procFileA.pid()
                  << " procFileB=" << procFileB.pid()
                  << " procRoot=" << procRoot.pid() << "\n";

        // All processes run a fixed number of iterations and exit on their own.
        // Wait for all four to complete, as long as they get further: a slow
        // machine is not an error, a stall is.
        std::optional<bool> listResult;
        std::optional<bool> fileAResult;
        std::optional<bool> fileBResult;
        std::optional<bool> fileRootResult;
        std::string outcome = "all children exited";
        const auto waitStart = std::chrono::steady_clock::now();
        auto lastProgress = waitStart;
        uint64_t lastSteps = 0;
        while (true) {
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
            const auto now = std::chrono::steady_clock::now();
            const uint64_t steps = progress.GetBytes() + progress.GetListings();
            if (steps != lastSteps) {
                lastSteps = steps;
                lastProgress = now;
            } else if (now - lastProgress >= StallLimit) {
                outcome = std::format("stalled, no progress for {} s", StallLimit.count());
                break;
            }
            if (now - waitStart >= ParallelReadCap()) {
                outcome = "hard cap exceeded while still progressing";
                break;
            }
            std::this_thread::sleep_for(50ms);
        }

        std::string unfinished;
        unfinished += !listResult ? " procList" : "";
        unfinished += !fileAResult ? " procFileA" : "";
        unfinished += !fileBResult ? " procFileB" : "";
        unfinished += !fileRootResult ? " procRoot" : "";
        const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - waitStart).count();
        const double readMegabytes = static_cast<double>(progress.GetBytes()) / (1024 * 1024);
        constexpr size_t ExpectedMegabytes = ReadIterations * (FileASize + FileBSize + FileRootSize) / (1024ULL * 1024);
        waitReport = std::format("{}; read {:.0f} of {} MB in {:.1f} s ({:.1f} MB/s), {} of {} listings; unfinished:{}",
            outcome, readMegabytes, ExpectedMegabytes, seconds, readMegabytes / seconds,
            progress.GetListings(), ListIterations, unfinished.empty() ? " none" : unfinished);
        std::cerr << "[test] " << waitReport << "\n";

        const bool anyStuck = !unfinished.empty();
        if (anyStuck) {
            // A process is stuck in a FUSE syscall (e.g. read waiting for a block that
            // never arrives). The stop flag cannot unblock a process waiting inside the
            // kernel. Close the FUSE session fd to send ENODEV to all blocked syscalls.
            //
            // Order matters: stop FUSE callbacks first so they don't race with scheduler
            // teardown, then drain the scheduler, cancel pending requests, destroy the fd.
            std::cerr << "[shutdown] stuck:" << unfinished << " — forcing shutdown\n";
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

    // Longer than ParallelReadCap(): this one ends the session under the children.
    const auto deadline = std::chrono::steady_clock::now() + ParallelReadCap() + FastTransport::Test::TimeLimit(60s);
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

    EXPECT_TRUE(testResult) << "Parallel list/read test had failures: " << waitReport;
}

#endif // __linux__
