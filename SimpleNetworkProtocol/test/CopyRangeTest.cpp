#include <gtest/gtest.h>

#ifdef __linux__

#include <chrono>
#include <cstddef>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <future>
#include <string>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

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
using FastTransport::Test::WaitFor;
using FastTransport::Test::WriteAll;

namespace {

ssize_t CopyRange(int from, off_t fromOffset, int target, off_t targetOffset, std::size_t length)
{
    return copy_file_range(from, &fromOffset, target, &targetOffset, length, 0);
}

// On the server. The client does not read files of this size ahead.
void MakeUncachedSource(const std::filesystem::path& path)
{
    std::ofstream(path) << "0123456789";
    std::filesystem::resize_file(path, 300'000);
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
// the bytes that are replaced. The client has all it copies.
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

// The same when the client does not have the bytes: the server copies.
TEST(CopyRangeTest, KeepsTheOrderWhenTheServerCopies)
{
    RunWithRestartableServer("copy_range_order2", 52600, {
                                                             [](RestartSetup& setup) {
                                                                 constexpr int Files = 20;
                                                                 // Before the client knows the directory.
                                                                 for (int i = 0; i < Files; ++i) {
                                                                     MakeUncachedSource(setup.server / ("source" + std::to_string(i)));
                                                                 }
                                                                 bool result = true;
                                                                 for (int i = 0; i < Files; ++i) {
                                                                     const std::string name = std::to_string(i);
                                                                     const int source = OpenRead(setup.mount / ("source" + name));
                                                                     const int target = OpenNew(setup.mount / ("target" + name));
                                                                     result = Check(source >= 0 && WriteAll(target, "abcdefghij", 0), "write") && result;
                                                                     result = Check(CopyRange(source, 2, target, 4, 3) == 3, "copy") && result;
                                                                     std::string text(10, ' ');
                                                                     result = Check(pread(target, text.data(), 10, 0) == 10, "read after") && SameContent(text, "abcd234hij", "the client") && result;
                                                                     result = Check(WriteAll(target, "Z", 5) && fsync(target) == 0, "write again") && result;
                                                                     result = SameContent(ReadWhole(setup.server / ("target" + name)), "abcd2Z4hij", "the server") && result;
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
                                                               MakeUncachedSource(setup.server / "source");
                                                               const int source = OpenRead(setup.mount / "source");
                                                               const int target = OpenNew(setup.mount / "target");
                                                               bool result = Check(source >= 0 && target >= 0 && fsync(target) == 0, "before");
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

#endif // __linux__
