#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <chrono>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <future>
#include <set>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>

#include "FileHelpers.hpp"
#include "RemoteServers.hpp"

using namespace std::chrono_literals;
using FastTransport::Test::Check;
using FastTransport::Test::Finishes;
using FastTransport::Test::OpenNew;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RestartSetup;
using FastTransport::Test::RunWithRestartableServer;
using FastTransport::Test::SameContent;
using FastTransport::Test::StatusOf;
using FastTransport::Test::SyncFile;
using FastTransport::Test::WaitFor;
using FastTransport::Test::WriteAll;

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

#endif // __linux__
