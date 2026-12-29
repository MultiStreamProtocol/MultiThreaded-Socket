#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <future>
#include <memory>
#include <sstream>
#include <string>
#include <sys/fsuid.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/utsname.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileHelpers.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "FileTree.hpp"
#include "RemoteServers.hpp"
#include "ServerFiles.hpp"

// What goes through a write-only file does not pass the kernel's page cache
// (SetDirectWrites). Other open files of the inode must not notice.

using FastTransport::TaskQueue::RemoteFileSystem;
using FastTransport::Test::Check;
using FastTransport::Test::CreateWith;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RunWithSlowServer;
using FastTransport::Test::SameContent;
using FastTransport::Test::SlowServer;
using FastTransport::Test::WaitFor;
using FastTransport::Test::WriteAll;

namespace {

int OpenAs(const std::filesystem::path& path, int flags)
{
    return open(path.c_str(), flags | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
}

std::string ReadAt(int file, std::size_t size, off_t offset)
{
    std::string text(size, '\0');
    const auto count = pread(file, text.data(), text.size(), offset);
    text.resize(count > 0 ? static_cast<std::size_t>(count) : 0);
    return text;
}

// Known once the kernel has asked for something. Otherwise the tests below say nothing about direct writes.
bool IsOnIfTheKernelIsNew()
{
    utsname system {};
    int major = 0;
    int minor = 0;
    uname(&system);
    std::istringstream version(std::data(system.release));
    char dot = 0;
    version >> major >> dot >> minor;
    const bool isNew = major > 6 || (major == 6 && minor >= 9);
    return Check(RemoteFileSystem::directWritesSafe == isNew, "direct writes are on");
}

mode_t ModeOf(const std::filesystem::path& path)
{
    struct stat status {};
    return stat(path.c_str(), &status) == 0 ? status.st_mode & 07777U : 0;
}

} // namespace

// The pages are filled again and again while the writes go on.
TEST(DirectWriteTest, OtherOpenFilesReadWhatWasWritten)
{
    RunWithSlowServer("direct_write", 54000, [](SlowServer& setup) {
        constexpr std::size_t Page = 4096;
        constexpr std::size_t Pages = 64;
        const auto path = setup.mount / "file";
        bool result = Check(CreateWith(path, std::string(Pages * Page, '-')), "create") && IsOnIfTheKernelIsNew();
        const int writer = OpenAs(path, O_WRONLY);
        const int reader = OpenAs(path, O_RDONLY);

        std::atomic<bool> stop { false };
        std::vector<std::jthread> others;
        constexpr int Readers = 3;
        others.reserve(Readers);
        for (int i = 0; i < Readers; ++i) {
            others.emplace_back([&] {
                const int file = OpenAs(path, O_RDONLY);
                while (!stop) {
                    (void)posix_fadvise(file, 0, 0, POSIX_FADV_DONTNEED);
                    (void)ReadAt(file, Pages * Page, 0);
                }
                close(file);
            });
        }
        for (std::size_t round = 0; round < 500 && result; ++round) {
            const std::string text(2 * Page, static_cast<char>('a' + (round % 26)));
            const auto offset = static_cast<off_t>((round * 7 % (Pages - 2)) * Page);
            result = Check(WriteAll(writer, text, offset), "write") && Check(ReadAt(reader, text.size(), offset) == text, "read after the write");
        }
        stop = true;
        others.clear();

        const int appender = OpenAs(path, O_WRONLY | O_APPEND); // NOLINT(bugprone-signed-bitwise)
        result = Check(write(appender, "tail", 4) == 4, "append") && result;
        result = SameContent(ReadAt(reader, 100, Pages * Page), "tail", "the reader sees the new end") && result;
        result = Check(fsync(appender) == 0, "fsync") && result;
        close(appender);
        close(writer);
        close(reader);
        return SameContent(ReadWhole(setup.server / "file"), ReadWhole(path), "server") && result;
    });
}

// The kernel does it itself only for writes through its page cache.
TEST(DirectWriteTest, WriteByAUserDropsTheSetUserIdBits)
{
    if (geteuid() != 0) {
        GTEST_SKIP() << "only root may write as another user";
    }
    RunWithSlowServer("direct_suid", 54300, [](SlowServer& setup) {
        const auto path = setup.mount / "program";
        bool result = Check(CreateWith(path, "content"), "create") && IsOnIfTheKernelIsNew() && Check(chmod(path.c_str(), 06777) == 0, "chmod");
        result = Check(WaitFor([&] { return ModeOf(setup.server / "program") == 06777U; }), "the server has the bits") && result;

        // For this thread only. It takes the right to keep the bits away too.
        auto work = std::async(std::launch::async, [&] {
            constexpr uid_t User = 1000;
            setfsuid(User);
            const int file = OpenAs(path, O_WRONLY);
            const bool written = file >= 0 && WriteAll(file, "CON", 0) && fsync(file) == 0;
            close(file);
            return written;
        });
        result = Check(work.get(), "write as a user") && result;
        result = Check(ModeOf(setup.server / "program") == 0777U, "the server dropped the bits") && result;
        return Check(WaitFor([&] { return ModeOf(path) == 0777U; }), "the client shows it") && result;
    });
}

// The server writes them past its own page cache too, if packets carry whole pages, and
// then several at a time (DirectWrites).
TEST(DirectWriteTest, LargeWritesPastTheServersPageCache)
{
    RunWithSlowServer("direct_server", 54100, [](SlowServer& setup) {
        setup.tree.GetServerFiles().SetDirectWrites(true);
        constexpr std::size_t Chunk = 1024UL * 1024;
        constexpr std::size_t Chunks = 10;
        const auto path = setup.mount / "file";
        const int file = open(path.c_str(), O_CREAT | O_WRONLY | O_CLOEXEC, 0644); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        std::string expected(Chunk * Chunks, '\0');
        bool result = Check(file >= 0, "open");
        const auto write = [&](std::size_t offset, std::size_t size, char byte) {
            // Whole pages: otherwise the kernel cuts the write.
            const std::unique_ptr<char, decltype(&std::free)> bytes(static_cast<char*>(std::aligned_alloc(4096, Chunk)), &std::free); // NOLINT(cppcoreguidelines-no-malloc, hicpp-no-malloc)
            std::fill_n(bytes.get(), size, byte);
            expected.replace(offset, size, size, byte);
            result = Check(pwrite(file, bytes.get(), size, static_cast<off_t>(offset)) == static_cast<ssize_t>(size), "write") && result;
        };
        // Again over the same bytes, with small ones in between, and from the end.
        for (const char pass : { 'a', 'A' }) {
            for (std::size_t i = 0; i < Chunks; ++i) {
                write(i * Chunk, Chunk, static_cast<char>(pass + (i % 10)));
                if (i % 5 == 4) {
                    write((i * Chunk) - 50, 100, '-');
                }
            }
        }
        for (std::size_t i = Chunks; i > Chunks / 2; --i) {
            write((i - 1) * Chunk, Chunk, 'z');
        }
        result = Check(fsync(file) == 0 && close(file) == 0, "fsync") && result;
        struct stat status {};
        result = Check(stat(path.c_str(), &status) == 0 && std::cmp_equal(status.st_size, expected.size()), "size") && result;
        result = Check(ReadWhole(setup.server / "file") == expected, "on the server") && result;
        return Check(ReadWhole(path) == expected, "through the mount") && result;
    });
}

#endif // __linux__
