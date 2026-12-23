#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "InotifyWatcher.hpp"
#include "WatchEventType.hpp"

namespace {

using namespace std::chrono_literals;
using FastTransport::FileSystem::InotifyWatcher;
using FastTransport::FileSystem::WatchEvent;

constexpr auto Timeout = 3s;

void Write(const std::filesystem::path& file)
{
    std::ofstream(file) << "data";
}

// A watched directory next to one that is not watched, on one filesystem.
class InotifyWatcherTest : public testing::Test {
protected:
    InotifyWatcherTest()
    {
        std::filesystem::remove_all(base);
        std::filesystem::create_directories(root);
        std::filesystem::create_directories(outside);
    }
    void TearDown() override
    {
        thread = {};
        std::filesystem::remove_all(base);
    }

    // From here on changes are watched; they are reported after StartReading.
    void Watch()
    {
        watcher.emplace(root, [this](const WatchEvent& event) {
            const std::scoped_lock lock(mutex);
            events.push_back(event.path);
            changed.notify_all(); }, FastTransport::FileSystem::DrainHooks {});
    }
    void StartReading()
    {
        thread = std::jthread([this](std::stop_token stop) { watcher->Run(stop); });
    }

    bool Reported(const std::filesystem::path& path, std::chrono::seconds timeout)
    {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, timeout, [&] { return std::ranges::find(events, path) != events.end(); });
    }
    // Every change made before is reported by now.
    void Sync()
    {
        const auto marker = root / ("marker" + std::to_string(++markers));
        Write(marker);
        ASSERT_TRUE(Reported(marker, Timeout));
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::filesystem::path base = "/tmp/inotify_watcher_test";
    std::filesystem::path root = base / "root";
    std::filesystem::path outside = base / "outside";
    int markers = 0;
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<std::filesystem::path> events;
    std::optional<InotifyWatcher> watcher;
    std::jthread thread;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

// Only IN_CREATE added watches: nothing that happened in a directory moved
// into the export was reported.
TEST_F(InotifyWatcherTest, DirectoryMovedInIsWatched)
{
    std::filesystem::create_directories(outside / "dir" / "sub");
    Watch();
    StartReading();
    std::filesystem::rename(outside / "dir", root / "dir");
    Sync();

    Write(root / "dir" / "file");
    Write(root / "dir" / "sub" / "file");
    EXPECT_TRUE(Reported(root / "dir" / "file", Timeout));
    EXPECT_TRUE(Reported(root / "dir" / "sub" / "file", Timeout));
}

// A rename inside the export, by the client too: the directory lost its
// watch, and its subdirectories went on under their old paths.
TEST_F(InotifyWatcherTest, RenamedDirectoryIsReportedUnderItsNewPath)
{
    std::filesystem::create_directories(root / "old" / "sub");
    Watch();
    StartReading();
    std::filesystem::rename(root / "old", root / "new");
    Sync();

    Write(root / "new" / "file");
    Write(root / "new" / "sub" / "file");
    EXPECT_TRUE(Reported(root / "new" / "file", Timeout));
    EXPECT_TRUE(Reported(root / "new" / "sub" / "file", Timeout));
    EXPECT_FALSE(Reported(root / "old" / "sub" / "file", 0s));
}

// The change follows the rename at once, before the watcher has read either.
TEST_F(InotifyWatcherTest, ChangeRightAfterARenameIsReported)
{
    std::filesystem::create_directories(root / "old" / "sub");
    Watch();
    std::filesystem::rename(root / "old", root / "new");
    Write(root / "new" / "file");
    Write(root / "new" / "sub" / "file");
    StartReading();
    EXPECT_TRUE(Reported(root / "new" / "file", Timeout));
    EXPECT_TRUE(Reported(root / "new" / "sub" / "file", Timeout));
}

// Out of the export and back before the watcher has read it.
TEST_F(InotifyWatcherTest, DirectoryMovedOutAndBackIsWatched)
{
    std::filesystem::create_directories(root / "dir" / "sub");
    Watch();
    std::filesystem::rename(root / "dir", outside / "dir");
    std::filesystem::rename(outside / "dir", root / "dir");
    StartReading();
    Sync();
    Write(root / "dir" / "sub" / "file");
    EXPECT_TRUE(Reported(root / "dir" / "sub" / "file", Timeout));
}

// Its subdirectories stayed watched under paths the export no longer has:
// changes outside were reported, for a new directory of the same name.
TEST_F(InotifyWatcherTest, DirectoryMovedOutIsNotWatched)
{
    std::filesystem::create_directories(root / "dir" / "sub");
    Watch();
    StartReading();
    std::filesystem::rename(root / "dir", outside / "dir");
    Sync();
    std::filesystem::create_directories(root / "dir" / "sub");
    Sync();

    Write(outside / "dir" / "sub" / "outside");
    Sync();
    EXPECT_FALSE(Reported(root / "dir" / "sub" / "outside", 0s));
    Write(root / "dir" / "sub" / "inside");
    EXPECT_TRUE(Reported(root / "dir" / "sub" / "inside", Timeout));
}

#endif // __linux__
