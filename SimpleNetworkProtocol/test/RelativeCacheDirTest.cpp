#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <future>
#include <string>
#include <system_error>
#include <unistd.h>
#include <vector>

#include "ClientSettings.hpp"
#include "FileHelpers.hpp"
#include "RemoteServers.hpp"

using namespace std::chrono_literals;
using FastTransport::TaskQueue::ClientSettings;
using FastTransport::Test::Check;
using FastTransport::Test::Finishes;
using FastTransport::Test::FuseBlockSize;
using FastTransport::Test::OpenNew;
using FastTransport::Test::Pattern;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RestartSetup;
using FastTransport::Test::RunWithRestartableServer;
using FastTransport::Test::SameContent;
using FastTransport::Test::WaitFor;
using FastTransport::Test::WriteAll;

namespace {

constexpr const char* StartDirectory = "/tmp/relative_cache_dir";

bool HasCacheFile(const std::filesystem::path& cache, const std::string& content)
{
    std::error_code error;
    return std::ranges::any_of(std::filesystem::directory_iterator(cache, error), [&content](const auto& entry) {
        return entry.path().filename().string().starts_with("leaf-") && ReadWhole(entry.path()) == content;
    });
}

bool HasJournalFile(const std::filesystem::path& cache)
{
    std::error_code error;
    return std::ranges::any_of(std::filesystem::directory_iterator(cache / "journal", error), [](const auto& entry) { return entry.path().filename() != "lock"; });
}

bool KeepsCacheAndJournal(const RestartSetup& setup)
{
    const std::filesystem::path cache = std::filesystem::path(StartDirectory) / "relative_client_cache";
    const std::string text = Pattern(2 * FuseBlockSize, 3);
    const int file = OpenNew(setup.mount / "file");
    // The server has answered: the journal has its owner.
    bool result = Check(file >= 0 && fsync(file) == 0, "before");

    // From here only the client keeps what is written. It confirms a write before the
    // files have it.
    setup.link.DropAnswers(true);
    auto written = std::async(std::launch::async, [&] { return WriteAll(file, text, 0); });
    result = Check(Finishes(written, 10s), "the write returns without the server") && result;
    result = Check(WaitFor([&] { return HasCacheFile(cache, text); }), "the cache file has the data") && result;
    result = Check(WaitFor([&] { return HasJournalFile(cache); }), "the journal has a file") && result;
    std::error_code error;
    result = Check(std::filesystem::equivalent(".", StartDirectory, error), "the working directory is the same") && result;
    // A write that still waits needs the answer.
    setup.link.DropAnswers(false);

    result = Check(written.get(), "write") && result;
    result = Check(fsync(file) == 0, "fsync") && result;
    close(file);
    return SameContent(ReadWhole(setup.server / "file"), text, "server") && result;
}

} // namespace

// The mount changed the working directory to "/", and files opened later in a
// relative cache directory were looked for there.
TEST(RelativeCacheDirTest, CacheAndJournalWorkAfterTheMount)
{
    const auto before = std::filesystem::current_path();
    std::filesystem::remove_all(StartDirectory);
    std::filesystem::create_directories(StartDirectory);
    std::filesystem::current_path(StartDirectory);

    const std::vector<const char*> args { "127.0.0.1", "1234", "/mnt/x", "./relative_client_cache" };
    const std::filesystem::path cache = ClientSettings::Parse(args).cacheDir;
    RunWithRestartableServer("relative_cache", 53900, { KeepsCacheAndJournal }, {}, cache);

    std::filesystem::current_path(before);
}

#endif // __linux__
