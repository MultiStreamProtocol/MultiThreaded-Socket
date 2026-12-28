#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <future>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>

#include "FileHelpers.hpp"
#include "NameChanges.hpp"
#include "RemoteServers.hpp"

using namespace std::chrono_literals;
using FastTransport::Test::ChangeNames;
using FastTransport::Test::Check;
using FastTransport::Test::Finishes;
using FastTransport::Test::MadeAllChanges;
using FastTransport::Test::NamesAreChanged;
using FastTransport::Test::OpenNew;
using FastTransport::Test::Pattern;
using FastTransport::Test::PrepareNames;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RestartSetup;
using FastTransport::Test::RunWithRestartableServer;
using FastTransport::Test::SameContent;
using FastTransport::Test::SyncFile;
using FastTransport::Test::WaitFor;
using FastTransport::Test::WriteAll;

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

// The data of a write is gone from the client's disk when it has to be sent again. The
// server must not get anything else for it.
TEST(ServerRestartTest, WriteThatCannotBeReadBackIsReported)
{
    RunWithRestartableServer("server_restart_unreadable", 42800, {
                                                                     [](RestartSetup& setup) {
                                                                         const int file = OpenNew(setup.mount / "file");
                                                                         bool result = Check(file >= 0 && WriteAll(file, "0123456789", 0) && fsync(file) == 0, "before");
                                                                         setup.remote.Stop();
                                                                         result = Check(WriteAll(file, "lost", 2), "write without the server") && result;
                                                                         for (const auto& entry : std::filesystem::directory_iterator("/tmp/server_restart_unreadable_cache")) {
                                                                             if (entry.path().filename().string().starts_with("leaf-")) {
                                                                                 std::filesystem::remove(entry.path());
                                                                             }
                                                                         }
                                                                         setup.remote.Start();
                                                                         result = Check(fsync(file) == -1 && errno == EIO, "fsync tells") && result;
                                                                         result = SameContent(ReadWhole(setup.server / "file"), "0123456789", "server") && result;
                                                                         result = Check(WriteAll(file, "new", 5) && fsync(file) == 0, "the client goes on") && result;
                                                                         close(file);
                                                                         return SameContent(ReadWhole(setup.server / "file"), "01234new89", "server after") && result;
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

// The server's system went down after a write was noted as done, but before its
// data was on the disk or the client had the answer. The new server does not
// write it again, and fsync succeeded for a file without the data.
TEST(ServerRestartTest, WriteLostWithTheServersSystemIsReported)
{
    RunWithRestartableServer("server_reboot", 52600, {
                                                         [](RestartSetup& setup) {
                                                             const int file = OpenNew(setup.mount / "file");
                                                             const std::string text = Pattern(100000, 4);
                                                             bool result = Check(file >= 0 && fsync(file) == 0, "before");
                                                             setup.link.DropAnswers(true);
                                                             result = Check(WriteAll(file, text, 0), "write") && result;
                                                             result = Check(WaitFor([&] { return ReadWhole(setup.server / "file") == text; }), "the server wrote it") && result;
                                                             std::this_thread::sleep_for(300ms); // it notes that just after
                                                             setup.remote.Stop();
                                                             std::filesystem::resize_file(setup.server / "file", 0);
                                                             setup.link.DropAnswers(false);
                                                             setup.link.FakeReboot(true);
                                                             setup.remote.Start();

                                                             const int synced = fsync(file);
                                                             const int error = errno;
                                                             const bool reported = synced == -1 && error == EIO;
                                                             result = Check(reported || (synced == 0 && ReadWhole(setup.server / "file") == text), "the data is there or fsync fails") && result;
                                                             result = Check(WriteAll(file, text, 0) && fsync(file) == 0, "write it again") && result;
                                                             result = SameContent(ReadWhole(setup.server / "file"), text, "server") && result;
                                                             close(file);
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

#endif // __linux__
