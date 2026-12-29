#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "FileHelpers.hpp"
#include "NameChanges.hpp"
#include "RemoteServers.hpp"

using FastTransport::Test::ChangeNames;
using FastTransport::Test::Check;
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

// The journal has only the places in the cache files of what was written. The cache
// drops such a file, or a part of it, and later writes go over it.
TEST(ClientCrashTest, WritesAreSentFromTheCacheFiles)
{
    const std::string text = Pattern(4000000, 3);
    const std::string over = Pattern(1500000, 5);
    const std::filesystem::path journal = "/tmp/client_crash_cache_journal/one";
    const std::filesystem::path cache = "/tmp/client_crash_cache_cache";
    const auto cacheFiles = [&] {
        return std::ranges::count_if(std::filesystem::directory_iterator(cache), [](const auto& entry) { return entry.path().filename().string().starts_with("leaf-"); });
    };
    RunWithRestartableServer("client_crash_cache", 42500, {
                                                              [&](RestartSetup& setup) {
                                                                  // The client knows all names in a directory it made.
                                                                  const auto sub = setup.mount / "sub";
                                                                  bool result = Check(mkdir(sub.c_str(), 0755) == 0, "mkdir");
                                                                  const int old = OpenNew(sub / "old");
                                                                  result = Check(old >= 0 && WriteAll(old, text, 0) && fsync(old) == 0, "before") && result;
                                                                  setup.remote.Stop();
                                                                  result = Check(WriteAll(old, over, 1000000), "over what the server has") && result;
                                                                  result = Check(ftruncate(old, 2000000) == 0 && WriteAll(old, "end", 3000000), "a hole") && result;
                                                                  const int gone = OpenNew(sub / "gone");
                                                                  result = Check(gone >= 0 && WriteAll(gone, text, 0) && rename((sub / "gone").c_str(), (sub / "moved").c_str()) == 0, "moved") && result;
                                                                  const int twice = OpenNew(sub / "twice");
                                                                  result = Check(twice >= 0 && WriteAll(twice, text, 0) && WriteAll(twice, over, 500000), "written twice") && result;
                                                                  for (const auto& entry : std::filesystem::directory_iterator(journal)) {
                                                                      result = Check(!ReadWhole(entry.path()).contains(text.substr(100000, 1000)), "no copy in the journal") && result;
                                                                  }
                                                                  setup.crash();
                                                                  close(old);
                                                                  close(gone);
                                                                  close(twice);
                                                                  return result;
                                                              },
                                                              [&](RestartSetup& setup) {
                                                                  const auto left = cacheFiles();
                                                                  bool result = Check(SyncFile(setup.mount), "fsync");
                                                                  std::string old = text;
                                                                  old.replace(1000000, over.size(), over);
                                                                  old.resize(2000000);
                                                                  old.resize(3000000);
                                                                  result = SameContent(ReadWhole(setup.server / "sub" / "old"), old + "end", "old") && result;
                                                                  result = SameContent(ReadWhole(setup.server / "sub" / "moved"), text, "moved") && result;
                                                                  std::string twice = text;
                                                                  twice.replace(500000, over.size(), over);
                                                                  result = SameContent(ReadWhole(setup.server / "sub" / "twice"), twice, "twice") && result;
                                                                  return Check(left >= 3, "the files of the first client were kept") && Check(cacheFiles() < left, "and are not needed any more") && result;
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
