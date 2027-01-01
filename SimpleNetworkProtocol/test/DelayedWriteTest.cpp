#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <random>
#include <set>
#include <string>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "ClientTaskScheduler.hpp"
#include "FileHelpers.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "HeaderTypes.hpp"
#include "IClientTaskScheduler.hpp"
#include "MountHelpers.hpp"
#include "Packet.hpp"
#include "RemoteServers.hpp"
#include "TestPacketSize.hpp"
#include "UnsyncedChanges.hpp"

// Writes the client confirms before the server has them. The server is behind
// a UdpProxy, which can hold back everything between the two.

using namespace std::chrono_literals;
using FastTransport::Protocol::Packet;
using FastTransport::TaskQueue::RemoteFileSystem;
using FastTransport::Test::Check;
using FastTransport::Test::CreateWith;
using FastTransport::Test::Finishes;
using FastTransport::Test::Noise;
using FastTransport::Test::OpenNew;
using FastTransport::Test::Pattern;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RunWithSlowServer;
using FastTransport::Test::SameContent;
using FastTransport::Test::SlowServer;
using FastTransport::Test::SyncFile;
using FastTransport::Test::UnmountAt;
using FastTransport::Test::WaitFor;
using FastTransport::Test::WaitForExists;
using FastTransport::Test::WriteAll;
using FastTransport::Test::WriteBacklog;

TEST(DelayedWriteTest, WritesDoNotWaitForTheServer)
{
    RunWithSlowServer("delayed_write", 35300, [](SlowServer& setup) {
        const std::string text = Pattern(300UL * 1024, 0);
        const int file = OpenNew(setup.mount / "file");
        std::filesystem::create_directory(setup.mount / "d");
        const int gone = OpenNew(setup.mount / "d" / "gone");
        bool result = Check(file >= 0 && gone >= 0, "create");
        // A create does not wait for the server either.
        result = Check(fsync(file) == 0, "fsync of the new file") && result;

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
        // The fsync of a file overtakes the changes of others: the unlink needs that of its directory.
        const int directory = open((setup.mount / "d").c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); // NOLINT(hicpp-vararg, cppcoreguidelines-pro-type-vararg, bugprone-signed-bitwise)
        result = Check(directory >= 0 && fsync(directory) == 0, "fsync of the directory") && result;
        result = Check(!std::filesystem::exists(setup.server / "d" / "gone"), "the unlinked file is gone on the server") && result;
        close(directory);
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
        setup.tree.GetClientSession().GetUnsyncedChanges().SetLimit(4 * Part);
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
        bool result = Check(CreateWith(setup.server / "remote", text) && WaitForExists(setup.mount / "remote", true), "create on the server");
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
        auto& unsynced = setup.tree.GetClientSession().GetUnsyncedChanges();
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
        const std::string text = Noise(12UL * 1024 * 1024, 8);
        const int big = OpenNew(setup.mount / "big");
        result = Check(big >= 0 && fsync(big) == 0, "the server has the file") && result;
        result = result && WriteBacklog(setup.link, big, text, setup.server / "big");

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
        const std::string text = Noise(12UL * 1024 * 1024, 11);
        const int big = OpenNew(setup.mount / "big");
        const int known = open((setup.mount / "known").c_str(), O_RDWR | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        result = Check(big >= 0 && known >= 0 && fsync(big) == 0, "the server has the file") && result;
        result = result && WriteBacklog(setup.link, big, text, setup.server / "big");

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
        auto others = pool->Take({}, 1, FastTransport::Protocol::ScalePackets(22000, FastTransport::Test::PayloadSize()), 0, 0ms);
        const std::size_t free = pool->CountFree();
        std::string text = Pattern(12UL * 1024 * 1024, 12);
        result = Check(free * FastTransport::Test::PayloadSize() < text.size(), "the packets are used again") && result;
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
        setup.tree.GetClientSession().SetServerTimeout(5s);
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

#endif // __linux__
