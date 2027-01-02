#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <iostream>
#include <memory>
#include <random>
#include <stop_token>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileHandle.hpp"
#include "FileHelpers.hpp"
#include "FuseRequestTracker.hpp"
#include "KernelReadAhead.hpp"
#include "MountHelpers.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteServers.hpp"
#include "TestTime.hpp"

namespace {

using namespace std::chrono_literals;
using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::KernelReadAhead;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Test::RunWithSlowServer;
using FastTransport::Test::SlowServer;

constexpr fuse_ino_t FileInode = 2;
constexpr off_t FileSize = 1024L * 1024;
constexpr double Timeout = 1000.0;
constexpr auto ApplicationFile = static_cast<RemoteFileId>(7); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)

// A file system of one file.
struct OneFile {
    std::unique_ptr<KernelReadAhead> kernel;
    std::atomic<off_t> read { 0 };
    std::atomic<int> opens { 0 };
    std::atomic<int> releases { 0 };
} __attribute__((aligned(32)));

OneFile& GetFile(fuse_req_t request) { return *static_cast<OneFile*>(fuse_req_userdata(request)); }

struct stat Attributes(fuse_ino_t inode)
{
    struct stat attr {};
    attr.st_ino = inode;
    attr.st_mode = inode == FUSE_ROOT_ID ? S_IFDIR | 0755 : S_IFREG | 0444; // NOLINT(bugprone-signed-bitwise)
    attr.st_nlink = 1;
    attr.st_size = inode == FUSE_ROOT_ID ? 0 : FileSize;
    return attr;
}

fuse_lowlevel_ops GetOperations()
{
    fuse_lowlevel_ops operations {};
    operations.lookup = [](fuse_req_t request, fuse_ino_t /*parent*/, const char* /*name*/) {
        fuse_entry_param entry {};
        entry.ino = FileInode;
        entry.attr = Attributes(FileInode);
        entry.attr_timeout = Timeout;
        entry.entry_timeout = Timeout;
        fuse_reply_entry(request, &entry);
    };
    operations.getattr = [](fuse_req_t request, fuse_ino_t inode, fuse_file_info* /*fileInfo*/) {
        const struct stat attr = Attributes(inode);
        fuse_reply_attr(request, &attr, Timeout);
    };
    operations.open = [](fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo) {
        auto& file = GetFile(request);
        file.opens++;
        FUSE_TRACK(request, "open");
        EXPECT_TRUE(file.kernel->ReplyToOpen(request, inode, *fileInfo));
    };
    operations.release = [](fuse_req_t request, fuse_ino_t /*inode*/, fuse_file_info* fileInfo) {
        auto& file = GetFile(request);
        FUSE_TRACK(request, "release");
        EXPECT_TRUE(file.kernel->ReplyToRelease(request, reinterpret_cast<const FileHandle*>(fileInfo->fh))); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
        file.releases++;
    };
    operations.read = [](fuse_req_t request, fuse_ino_t /*inode*/, std::size_t size, off_t /*offset*/, fuse_file_info* fileInfo) {
        const auto* const handle = reinterpret_cast<const FileHandle*>(fileInfo->fh); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
        EXPECT_TRUE(handle->readsAhead);
        EXPECT_EQ(handle->remoteFile, ApplicationFile);
        const std::vector<char> data(size, 'x');
        GetFile(request).read += static_cast<off_t>(size);
        fuse_reply_buf(request, data.data(), size);
    };
    return operations;
}

bool WaitUntil(const std::function<bool()>& condition, std::chrono::seconds limit)
{
    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(limit);
    while (!condition()) {
        if (std::chrono::steady_clock::now() > deadline) {
            return false;
        }
        std::this_thread::sleep_for(5ms);
    }
    return true;
}

bool IsInPageCache(int file, off_t offset)
{
    const auto page = static_cast<std::size_t>(sysconf(_SC_PAGESIZE));
    void* const memory = mmap(nullptr, page, PROT_READ, MAP_SHARED, file, offset);
    if (memory == MAP_FAILED) { // NOLINT(cppcoreguidelines-pro-type-cstyle-cast,performance-no-int-to-ptr)
        return false;
    }
    unsigned char resident = 0;
    const int result = mincore(memory, page, &resident);
    munmap(memory, page);
    return result == 0 && (resident & 1U) != 0;
}

} // namespace

// It reads the file it was given, and closes it: an open file would keep the mount from being
// unmounted. If another file has the name by now, nothing is read.
TEST(KernelReadAheadTest, ReadsNothingButTheFileItWasGiven)
{
    const std::string mountPoint = "/tmp/mnt_kernel_read_ahead";
    FastTransport::Test::LazyUnmountAt(mountPoint.c_str()); // leftover from a crashed run
    std::filesystem::create_directories(mountPoint);
    OneFile file;
    file.kernel = std::make_unique<KernelReadAhead>(mountPoint);
    const auto operations = GetOperations();
    std::string program = "KernelReadAheadTest";
    std::array<char*, 1> argv = { program.data() };
    fuse_args args = FUSE_ARGS_INIT(static_cast<int>(argv.size()), argv.data());
    fuse_session* const session = fuse_session_new(&args, &operations, sizeof(operations), &file);
    fuse_opt_free_args(&args);
    ASSERT_NE(session, nullptr);
    ASSERT_EQ(fuse_session_mount(session, mountPoint.c_str()), 0);
    std::jthread loop([session] { fuse_session_loop(session); });

    KernelReadAhead::Part part { .inode = FileInode + 1, .path = "file", .remoteFile = ApplicationFile, .begin = 0, .end = FileSize };
    file.kernel->Read(KernelReadAhead::Part(part));
    EXPECT_TRUE(WaitUntil([&] { return file.opens > 0; }, 10s));
    std::this_thread::sleep_for(20ms);
    EXPECT_EQ(file.read, 0);

    part.inode = FileInode;
    file.kernel->Read(std::move(part));
    EXPECT_TRUE(WaitUntil([&] { return file.read == FileSize; }, 10s)) << file.read;
    EXPECT_TRUE(WaitUntil([&] { return file.releases == 1; }, 10s));

    FastTransport::Test::UnmountAt(mountPoint.c_str());
    loop.join();
    fuse_session_unmount(session);
    file.kernel.reset();
    fuse_session_destroy(session);
}

// The pages were made by the thread of the application before: it did nothing else.
TEST(KernelReadAheadTest, TheKernelHasTheFileBeforeItIsRead)
{
    RunWithSlowServer("kernel_ahead", 50300, [](SlowServer& setup) {
        constexpr std::size_t Size = 24UL << 20U;
        bool result = FastTransport::Test::CreateWith(setup.server / "file", std::string(Size, 'x'));
        const int file = open((setup.mount / "file").c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        constexpr std::size_t Step = 1UL << 20U;
        // Far more than the kernel itself reads ahead.
        constexpr off_t Far = 4L * 1024 * 1024;
        std::vector<char> buffer(Step);
        bool isAhead = false;
        for (off_t offset = 0; !isAhead && std::cmp_less(offset + Far, Size); offset += static_cast<off_t>(Step)) {
            result = pread(file, buffer.data(), Step, offset) == static_cast<ssize_t>(Step) && result;
            isAhead = WaitUntil([&] { return IsInPageCache(file, offset + Far); }, 1s);
        }
        result = FastTransport::Test::Check(isAhead, "the kernel reads ahead") && result;
        close(file);
        return result;
    });
}

// What an application writes while the kernel reads ahead stays, also through the
// descriptor that reads.
TEST(KernelReadAheadTest, WritesOfAFileThatIsReadStay)
{
    RunWithSlowServer("kernel_ahead_writes", 50600, [](SlowServer& setup) {
        constexpr std::size_t Size = 20UL << 20U;
        constexpr std::size_t Step = 1UL << 20U;
        constexpr std::size_t Page = 4096;
        std::string expected(Size, 'x');
        bool result = FastTransport::Test::CreateWith(setup.server / "file", expected);
        const int file = open((setup.mount / "file").c_str(), O_RDWR | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        std::minstd_rand random(1); // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed): the same each time
        std::string buffer(Step, '\0');
        for (std::size_t offset = 0; offset < Size; offset += Step) {
            result = pread(file, buffer.data(), Step, static_cast<off_t>(offset)) == static_cast<ssize_t>(Step) && result;
            result = expected.compare(offset, Step, buffer) == 0 && result;
            for (int i = 0; i < 10; ++i) {
                const std::size_t place = (offset + Step + (random() % (KernelReadAhead::ThreadCount * Step * 2))) / Page * Page;
                if (place + Page <= Size) {
                    const std::string data(Page, static_cast<char>('a' + (i % 20)));
                    result = pwrite(file, data.data(), Page, static_cast<off_t>(place)) == static_cast<ssize_t>(Page) && result;
                    expected.replace(place, Page, data);
                }
            }
        }
        std::string read(Size, '\0');
        for (std::size_t offset = 0; offset < Size; offset += Step) {
            result = pread(file, &read.at(offset), Step, static_cast<off_t>(offset)) == static_cast<ssize_t>(Step) && result;
        }
        if (read != expected) {
            std::cerr << "the page cache has lost writes\n";
            result = false;
        }
        result = fsync(file) == 0 && result;
        close(file);
        if (FastTransport::Test::ReadWhole(setup.server / "file") != expected) {
            std::cerr << "the server has lost writes\n";
            result = false;
        }
        return result;
    });
}

#endif // __linux__
