#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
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

// An exported directory next to one that is not watched, on one filesystem.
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
    void Start()
    {
        watcher = std::make_unique<InotifyWatcher>(root, [this](const WatchEvent& event) {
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
    // The watches of a directory that left end when the watcher has read all events,
    // which is after it reported the last one.
    [[nodiscard]] bool WatchEnds(int watch) const
    {
        const auto deadline = std::chrono::steady_clock::now() + Timeout;
        while (watcher->IsWatched(watch)) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(1ms);
        }
        return true;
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
    std::unique_ptr<InotifyWatcher> watcher;
    std::jthread thread;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

// The whole export was walked and watched at the start: slow for a large one,
// and it runs into the kernel's limit of watches.
TEST_F(InotifyWatcherTest, OnlyRequestedDirectoriesAreWatched)
{
    std::filesystem::create_directories(root / "used" / "sub");
    std::filesystem::create_directories(root / "unused");
    Start();
    const int used = watcher->Watch(root / "used");
    EXPECT_NE(used, InotifyWatcher::NotWatched);
    EXPECT_TRUE(watcher->IsWatched(used));
    StartReading();
    std::filesystem::create_directories(root / "new");
    Sync();

    Write(root / "unused" / "file");
    Write(root / "used" / "sub" / "file");
    Write(root / "new" / "file");
    Write(root / "used" / "file");
    EXPECT_TRUE(Reported(root / "used" / "file", Timeout));
    Sync();
    EXPECT_FALSE(Reported(root / "unused" / "file", 0s));
    EXPECT_FALSE(Reported(root / "used" / "sub" / "file", 0s));
    EXPECT_FALSE(Reported(root / "new" / "file", 0s));

    // Watched while the watcher runs.
    EXPECT_NE(watcher->Watch(root / "unused"), InotifyWatcher::NotWatched);
    Write(root / "unused" / "second");
    EXPECT_TRUE(Reported(root / "unused" / "second", Timeout));
}

TEST_F(InotifyWatcherTest, UnwatchEndsTheWatchOfTheLastHolder)
{
    std::filesystem::create_directories(root / "dir");
    Start();
    const int watch = watcher->Watch(root / "dir");
    EXPECT_EQ(watcher->Watch(root / "dir"), watch);
    StartReading();

    watcher->Unwatch(watch);
    Write(root / "dir" / "first");
    EXPECT_TRUE(Reported(root / "dir" / "first", Timeout));
    watcher->Unwatch(watch);
    EXPECT_FALSE(watcher->IsWatched(watch));
    Write(root / "dir" / "second");
    Sync();
    EXPECT_FALSE(Reported(root / "dir" / "second", 0s));
    watcher->Unwatch(watch); // no effect
    EXPECT_EQ(watcher->Watch(root / "missing"), InotifyWatcher::NotWatched);
}

TEST_F(InotifyWatcherTest, DeletedDirectoryIsNotWatched)
{
    std::filesystem::create_directories(root / "dir");
    Start();
    const int watch = watcher->Watch(root / "dir");
    StartReading();
    std::filesystem::remove(root / "dir");
    Sync();
    EXPECT_FALSE(watcher->IsWatched(watch));
    std::filesystem::create_directories(root / "dir");
    EXPECT_NE(watcher->Watch(root / "dir"), InotifyWatcher::NotWatched);
    Write(root / "dir" / "file");
    EXPECT_TRUE(Reported(root / "dir" / "file", Timeout));
}

// A rename inside the export, by the client too: the watches go on under the
// new path, for the subdirectories as well.
TEST_F(InotifyWatcherTest, RenamedDirectoryIsReportedUnderItsNewPath)
{
    std::filesystem::create_directories(root / "old" / "sub");
    Start();
    const int watch = watcher->Watch(root / "old");
    watcher->Watch(root / "old" / "sub");
    StartReading();
    std::filesystem::rename(root / "old", root / "new");
    Sync();

    EXPECT_TRUE(watcher->IsWatched(watch));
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
    Start();
    watcher->Watch(root / "old");
    watcher->Watch(root / "old" / "sub");
    std::filesystem::rename(root / "old", root / "new");
    Write(root / "new" / "file");
    Write(root / "new" / "sub" / "file");
    StartReading();
    EXPECT_TRUE(Reported(root / "new" / "file", Timeout));
    EXPECT_TRUE(Reported(root / "new" / "sub" / "file", Timeout));
}

// Two directories change places: each keeps its own watch.
TEST_F(InotifyWatcherTest, ExchangedDirectoriesAreReportedUnderTheirNewPaths)
{
    std::filesystem::create_directories(root / "a" / "from_a");
    std::filesystem::create_directories(root / "b" / "from_b");
    Start();
    for (const auto* directory : { "a", "b", "a/from_a", "b/from_b" }) {
        watcher->Watch(root / directory);
    }
    ASSERT_EQ(renameat2(AT_FDCWD, (root / "a").c_str(), AT_FDCWD, (root / "b").c_str(), RENAME_EXCHANGE), 0);
    StartReading();
    Sync();
    Write(root / "a" / "from_b" / "file");
    Write(root / "b" / "from_a" / "file");
    EXPECT_TRUE(Reported(root / "a" / "from_b" / "file", Timeout));
    EXPECT_TRUE(Reported(root / "b" / "from_a" / "file", Timeout));
}

// Out of the export and back before the watcher has read it.
TEST_F(InotifyWatcherTest, DirectoryMovedOutAndBackIsWatched)
{
    std::filesystem::create_directories(root / "dir" / "sub");
    Start();
    watcher->Watch(root / "dir" / "sub");
    std::filesystem::rename(root / "dir", outside / "dir");
    std::filesystem::rename(outside / "dir", root / "dir");
    StartReading();
    Sync();
    Write(root / "dir" / "sub" / "file");
    EXPECT_TRUE(Reported(root / "dir" / "sub" / "file", Timeout));
}

// Changes outside must not be taken for those of a new directory of the same
// name.
TEST_F(InotifyWatcherTest, DirectoryMovedOutIsNotWatched)
{
    std::filesystem::create_directories(root / "dir" / "sub");
    Start();
    const int watch = watcher->Watch(root / "dir" / "sub");
    StartReading();
    std::filesystem::rename(root / "dir", outside / "dir");
    Sync();
    std::filesystem::create_directories(root / "dir" / "sub");
    Sync();

    EXPECT_TRUE(WatchEnds(watch));
    watcher->Watch(root / "dir" / "sub");
    Write(outside / "dir" / "sub" / "outside");
    Write(root / "dir" / "sub" / "inside");
    EXPECT_TRUE(Reported(root / "dir" / "sub" / "inside", Timeout));
    EXPECT_FALSE(Reported(root / "dir" / "sub" / "outside", 0s));
}

#endif // __linux__
