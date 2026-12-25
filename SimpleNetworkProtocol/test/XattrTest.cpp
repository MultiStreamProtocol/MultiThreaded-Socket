#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <future>
#include <linux/limits.h>
#include <optional>
#include <set>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/xattr.h>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <utility>

#include "FileHelpers.hpp"
#include "RemoteServers.hpp"

using namespace std::chrono_literals;
using FastTransport::Test::Check;
using FastTransport::Test::Finishes;
using FastTransport::Test::OpenNew;
using FastTransport::Test::Pattern;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RestartSetup;
using FastTransport::Test::RunWithRestartableServer;
using FastTransport::Test::SameContent;
using FastTransport::Test::WaitFor;
using FastTransport::Test::WriteAll;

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

#endif // __linux__
