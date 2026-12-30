#include <gtest/gtest.h>

#ifdef __linux__

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stop_token>
#include <vector>

#include "FileSystem/ResponseFuseNetworkJob.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "InotifyWatcher.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "MessageWriter.hpp"
#include "OwnChanges.hpp"
#include "ProcessInotifyEventJob.hpp"
#include "ServerJobHelpers.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::OwnChanges;
using FastTransport::FileSystem::WatchEvent;
using FastTransport::FileSystem::WatchEventType;
using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::ITaskScheduler;
using FastTransport::TaskQueue::Job;
using FastTransport::TaskQueue::ProcessInotifyEventJob;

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
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }

    std::vector<std::unique_ptr<Job>> jobs; // NOLINT(misc-non-private-member-variables-in-classes)
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

} // namespace

TEST(OwnChangesTest, ForgetUpToKeepsLaterChanges)
{
    OwnChanges changes;
    changes.Add("/share/dir//a");
    const std::uint64_t afterA = changes.StartPass();
    changes.Add("/share/dir/b");

    EXPECT_TRUE(changes.IsOwnChange("/share/dir/a"));
    EXPECT_TRUE(changes.IsOwnChange("/share/dir/b"));
    EXPECT_FALSE(changes.IsOwnChange("/share/dir/c"));

    changes.ForgetUpTo(afterA);
    EXPECT_FALSE(changes.IsOwnChange("/share/dir/a"));
    EXPECT_TRUE(changes.IsOwnChange("/share/dir/b"));

    // A path changed again after the snapshot stays.
    changes.Add("/share/dir/b");
    const std::uint64_t snapshot = changes.StartPass();
    changes.Add("/share/dir/b");
    changes.ForgetUpTo(snapshot);
    EXPECT_TRUE(changes.IsOwnChange("/share/dir/b"));
    changes.ForgetUpTo(changes.StartPass());
    EXPECT_FALSE(changes.IsOwnChange("/share/dir/b"));
}

// A write on another thread: its events may be processed before it ends.
TEST(OwnChangesTest, UnfinishedChangeIsNotForgotten)
{
    OwnChanges changes;
    changes.Begin("/a/b");
    EXPECT_TRUE(changes.IsOwnChange("/a/b"));
    changes.ForgetUpTo(changes.StartPass());
    EXPECT_TRUE(changes.IsOwnChange("/a/b"));
    changes.End("/a/b");
    EXPECT_TRUE(changes.IsOwnChange("/a/b"));
    changes.ForgetUpTo(changes.StartPass());
    EXPECT_FALSE(changes.IsOwnChange("/a/b"));
}

// Two writes to one file at the same time.
TEST(OwnChangesTest, ChangeIsUnfinishedUntilTheLastOneEnds)
{
    OwnChanges changes;
    changes.Begin("/a/b");
    changes.Begin("/a/b");
    changes.End("/a/b");
    changes.ForgetUpTo(changes.StartPass());
    EXPECT_TRUE(changes.IsOwnChange("/a/b"));
    changes.End("/a/b");
    changes.ForgetUpTo(changes.StartPass());
    EXPECT_FALSE(changes.IsOwnChange("/a/b"));
}

// Regression: every create, write and unlink the client made came back to it
// as an inotify notification, which dropped the entries and pages its kernel
// had just cached (xfstests generic/007 spent a third of its time on that).
TEST(OwnChangesTest, OwnChangeIsNotSentBackToTheClient)
{
    const std::filesystem::path root = "/tmp/own_changes_test";
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::filesystem::path file = root / "file";
    std::ofstream(file) << "data";

    FileTree tree(std::filesystem::path(root), root / "cache");
    RecordingScheduler scheduler;
    const WatchEvent created { .path = file, .name = "file", .type = WatchEventType::Created, .isDir = false };

    tree.GetServerFiles().GetOwnChanges().Add(file);
    ProcessInotifyEventJob(created, tree).ExecuteMainRead(std::stop_token(), scheduler);
    EXPECT_TRUE(scheduler.jobs.empty());
    EXPECT_EQ(tree.GetRoot().FindChild("file"), nullptr) << "the request handler, not the echo, updates the tree";

    // Once the watcher has read its queue, the same event is someone else's.
    tree.GetServerFiles().GetOwnChanges().ForgetUpTo(tree.GetServerFiles().GetOwnChanges().StartPass());
    ProcessInotifyEventJob(created, tree).ExecuteMainRead(std::stop_token(), scheduler);
    ASSERT_FALSE(scheduler.jobs.empty());
    FastTransport::Protocol::MessageWriter writer(FastTransport::Test::MakeFreePackets(4));
    dynamic_cast<FastTransport::TaskQueue::ResponseFuseNetworkJob&>(*scheduler.jobs.front()).ExecuteResponse({}, writer, tree);
    EXPECT_NE(tree.GetRoot().FindChild("file"), nullptr);

    std::filesystem::remove_all(root);
}

#endif // __linux__
