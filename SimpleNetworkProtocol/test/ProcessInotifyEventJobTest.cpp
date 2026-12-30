#include <gtest/gtest.h>

#ifdef __linux__

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <utility>
#include <vector>

#include "FileSystem/ResponseFuseNetworkJob.hpp"
#include "FileSystem/SendNotifyInvalEntryJob.hpp"
#include "FileSystem/SendNotifyInvalInodeJob.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "InotifyWatcher.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "ProcessInotifyEventJob.hpp"
#include "ServerJobHelpers.hpp"
#include "WatchEventType.hpp"

namespace {

using namespace std::chrono_literals;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::InotifyWatcher;
using FastTransport::FileSystem::WatchEvent;
using FastTransport::FileSystem::WatchEventType;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ITaskScheduler;
using FastTransport::TaskQueue::Job;
using FastTransport::TaskQueue::ProcessInotifyEventJob;
using FastTransport::TaskQueue::ResponseFuseNetworkJob;
using FastTransport::TaskQueue::SendNotifyInvalEntryJob;
using FastTransport::TaskQueue::SendNotifyInvalInodeJob;
using FastTransport::Test::MakeFreePackets;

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

WatchEvent Modified(const std::filesystem::path& path)
{
    return WatchEvent { .path = path, .name = path.filename(), .type = WatchEventType::Modified, .isDir = false };
}

// An entry of the root the client knows. Returns its inode.
std::uint64_t AddEntry(FileTree& tree, const std::string& name, std::filesystem::file_type type)
{
    return tree.GetServerFiles().IssueServerInode(tree.GetRoot().AddChild(std::filesystem::path(name), type, 0));
}

// The inode the client is told of, the only thing it is told. 0 if that is not
// what happens.
std::uint64_t ReportedInode(const RecordingScheduler& scheduler, FileTree& tree)
{
    EXPECT_EQ(scheduler.jobs.size(), 1U);
    if (scheduler.jobs.size() != 1) {
        return 0;
    }
    auto* const job = dynamic_cast<SendNotifyInvalInodeJob*>(scheduler.jobs.front().get());
    EXPECT_NE(job, nullptr);
    if (job == nullptr) {
        return 0;
    }
    MessageWriter writer(MakeFreePackets(4));
    job->ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    std::uint64_t inode = 0;
    reader >> type >> inode;
    EXPECT_EQ(type, MessageType::NotifyInvalInode);
    return inode;
}

std::uint64_t ReportedInode(const WatchEvent& event, FileTree& tree)
{
    RecordingScheduler scheduler;
    ProcessInotifyEventJob(event, tree).ExecuteMainRead({}, scheduler);
    return ReportedInode(scheduler, tree);
}

// An exported directory with a file in it, next to one that is not exported.
class ProcessInotifyEventJobTest : public testing::Test {
protected:
    ProcessInotifyEventJobTest()
    {
        std::filesystem::remove_all(base);
        std::filesystem::create_directories(root);
        std::filesystem::create_directories(outside);
        std::ofstream(root / "file") << "data";
    }
    void TearDown() override
    {
        std::filesystem::remove_all(base);
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::filesystem::path base = "/tmp/process_inotify_event_job_test";
    std::filesystem::path root = base / "export";
    std::filesystem::path outside = base / "outside";
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

// Regression: the path of the event was resolved on the disk, so a change of a
// link was reported for the file it leads to.
TEST_F(ProcessInotifyEventJobTest, LinkToAFileInTheExport)
{
    std::filesystem::create_symlink("file", root / "link");
    FileTree tree(std::filesystem::path(root), base / "cache");
    const std::uint64_t file = AddEntry(tree, "file", std::filesystem::file_type::regular);
    const std::uint64_t link = AddEntry(tree, "link", std::filesystem::file_type::symlink);

    EXPECT_EQ(ReportedInode(Modified(root / "link"), tree), link);
    EXPECT_EQ(ReportedInode(Modified(root / "file"), tree), file);
}

// Regression: nothing was reported.
TEST_F(ProcessInotifyEventJobTest, LinkOutOfTheExport)
{
    std::ofstream(outside / "file") << "data";
    std::filesystem::create_symlink(outside / "file", root / "link");
    FileTree tree(std::filesystem::path(root), base / "cache");
    const std::uint64_t link = AddEntry(tree, "link", std::filesystem::file_type::symlink);

    EXPECT_EQ(ReportedInode(Modified(root / "link"), tree), link);
}

// Regression: a link that cannot be resolved (ELOOP) was not reported.
TEST_F(ProcessInotifyEventJobTest, LinkToItself)
{
    std::filesystem::create_symlink("loop", root / "loop");
    FileTree tree(std::filesystem::path(root), base / "cache");
    const std::uint64_t loop = AddEntry(tree, "loop", std::filesystem::file_type::symlink);

    EXPECT_EQ(ReportedInode(Modified(root / "loop"), tree), loop);
}

TEST_F(ProcessInotifyEventJobTest, LinkToAMissingFile)
{
    std::filesystem::create_symlink("nowhere", root / "broken");
    FileTree tree(std::filesystem::path(root), base / "cache");
    const std::uint64_t broken = AddEntry(tree, "broken", std::filesystem::file_type::symlink);

    EXPECT_EQ(ReportedInode(Modified(root / "broken"), tree), broken);
}

// With the real watcher: its paths have to begin as those of the tree do.
TEST_F(ProcessInotifyEventJobTest, ExportGivenByALink)
{
    const std::filesystem::path alias = base / "alias";
    std::filesystem::create_directory_symlink(root, alias);
    std::filesystem::create_symlink("file", root / "link");
    FileTree tree(std::filesystem::path(alias), base / "cache");
    const std::uint64_t file = AddEntry(tree, "file", std::filesystem::file_type::regular);
    const std::uint64_t link = AddEntry(tree, "link", std::filesystem::file_type::symlink);

    std::vector<WatchEvent> events;
    {
        std::mutex mutex;
        std::condition_variable changed;
        InotifyWatcher watcher(alias, [&](const WatchEvent& event) {
            const std::scoped_lock lock(mutex);
            if (event.path == alias / "link") {
                events.push_back(event);
                changed.notify_all();
            } }, {});
        // As `touch -h` does.
        ASSERT_EQ(utimensat(AT_FDCWD, (alias / "link").c_str(), nullptr, AT_SYMLINK_NOFOLLOW), 0);

        const std::jthread thread([&watcher](std::stop_token stop) { watcher.Run(stop); });
        std::unique_lock lock(mutex);
        ASSERT_TRUE(changed.wait_for(lock, 3s, [&] { return !events.empty(); }));
    }

    EXPECT_EQ(events.front().type, WatchEventType::Modified);
    EXPECT_EQ(ReportedInode(events.front(), tree), link);
    EXPECT_EQ(ReportedInode(Modified(alias / "file"), tree), file);
}

// The parent path of an event has no slash at its end, the root has.
TEST_F(ProcessInotifyEventJobTest, RootWithATrailingSlash)
{
    const std::filesystem::path slashed = root / "";
    FileTree tree(std::filesystem::path(slashed), base / "cache");
    const std::uint64_t file = AddEntry(tree, "file", std::filesystem::file_type::regular);
    EXPECT_EQ(ReportedInode(Modified(slashed / "file"), tree), file);

    std::ofstream(root / "new") << "data";
    RecordingScheduler scheduler;
    const WatchEvent created { .path = slashed / "new", .name = "new", .type = WatchEventType::Created, .isDir = false };
    ProcessInotifyEventJob(created, tree).ExecuteMainRead({}, scheduler);
    ASSERT_EQ(scheduler.jobs.size(), 2U);
    EXPECT_NE(dynamic_cast<SendNotifyInvalEntryJob*>(scheduler.jobs.front().get()), nullptr);
    MessageWriter writer(MakeFreePackets(4));
    dynamic_cast<ResponseFuseNetworkJob&>(*scheduler.jobs.front()).ExecuteResponse({}, writer, tree);
    EXPECT_NE(tree.GetRoot().FindChild("new"), nullptr);
}

#endif // __linux__
