#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <vector>

#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "InotifyWatcher.hpp"
#include "ProcessInotifyEventJob.hpp"
#include "SendNotifyInvalAllJob.hpp"
#include "WatchEventType.hpp"

namespace {

using namespace std::chrono_literals;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::InotifyWatcher;
using FastTransport::FileSystem::WatchEvent;
using FastTransport::FileSystem::WatchEventType;
using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::ITaskScheduler;
using FastTransport::TaskQueue::Job;
using FastTransport::TaskQueue::ProcessInotifyEventJob;
using FastTransport::TaskQueue::SendNotifyInvalAllJob;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class RecordingScheduler : public ITaskScheduler {
public:
    void Schedule(std::unique_ptr<Job>&& job) override { jobs.push_back(std::move(job)); }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>&& /*job*/) override { }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }

    std::vector<std::unique_ptr<Job>> jobs; // NOLINT(misc-non-private-member-variables-in-classes)
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

} // namespace

// The kernel drops events once its queue is full and says so. The watcher
// ignored that: the client kept what it had cached of the changed files, and
// directories created meanwhile were never watched.
TEST(InotifyOverflowTest, OverflowIsReportedAndNewDirectoriesAreWatched)
{
    const std::filesystem::path root = "/tmp/inotify_overflow_test";
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::array<std::string, 2> files { root / "a", root / "b" };
    for (const auto& file : files) {
        std::ofstream(file) << "data";
    }

    std::mutex mutex;
    std::condition_variable changed;
    bool overflow = false;
    bool created = false;
    InotifyWatcher watcher(root, [&](const WatchEvent& event) {
        const std::scoped_lock lock(mutex);
        overflow = overflow || event.type == WatchEventType::Overflow;
        created = created || (event.type == WatchEventType::Created && event.path == root / "dir" / "sub" / "file");
        changed.notify_all(); }, {});

    std::size_t limit = 0;
    std::ifstream("/proc/sys/fs/inotify/max_queued_events") >> limit;
    ASSERT_GT(limit, 0U);
    // Alternately: the kernel merges equal events that follow each other.
    for (std::size_t i = 0; i < limit + 10; ++i) {
        ASSERT_EQ(utimensat(AT_FDCWD, files.at(i % 2).c_str(), nullptr, 0), 0);
    }
    std::filesystem::create_directories(root / "dir" / "sub");

    const std::jthread thread([&watcher](std::stop_token stop) { watcher.Run(stop); });
    std::unique_lock lock(mutex);
    EXPECT_TRUE(changed.wait_for(lock, 10s, [&] { return overflow; }));
    lock.unlock();
    std::ofstream(root / "dir" / "sub" / "file") << "data";
    lock.lock();
    EXPECT_TRUE(changed.wait_for(lock, 5s, [&] { return created; }));
    lock.unlock();
}

TEST(InotifyOverflowTest, OverflowIsSentToTheClient)
{
    FileTree tree("/tmp/inotify_overflow_send_test", "/tmp/inotify_overflow_send_test/cache");
    RecordingScheduler scheduler;
    ProcessInotifyEventJob(WatchEvent { .path = {}, .name = {}, .type = WatchEventType::Overflow, .isDir = false }, tree).ExecuteMainRead({}, scheduler);
    ASSERT_EQ(scheduler.jobs.size(), 1U);
    EXPECT_NE(dynamic_cast<SendNotifyInvalAllJob*>(scheduler.jobs.front().get()), nullptr);
}

#endif // __linux__
