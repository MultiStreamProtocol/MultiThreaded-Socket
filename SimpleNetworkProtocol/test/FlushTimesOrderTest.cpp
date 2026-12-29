#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <vector>

#include "FileCache/ReadReplyJob.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "FileSystem/RequestForgetMultiJob.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPacket.hpp"
#include "Leaf.hpp"

namespace {

using FastTransport::TaskQueue::RemoteFileSystem;

enum class Step : std::uint8_t {
    FlushTimes,
    Forget,
    Other,
};

// Records the order in which FUSE callbacks hand work to the scheduler.
// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class RecordingScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& job) override
    {
        steps.push_back(dynamic_cast<FastTransport::TaskQueue::RequestForgetMultiJob*>(job.get()) != nullptr ? Step::Forget : Step::Other);
    }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>&& /*job*/) override { }
    void ReturnFreeDiskPackets(FastTransport::Protocol::IPacket::List&& /*packets*/) override { }
    void ReturnFreeRecvPackets(FastTransport::Protocol::IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { steps.push_back(Step::FlushTimes); }
    void ScheduleReadReply(std::unique_ptr<FastTransport::FileCache::ReadReplyJob>&& job) override { job->Reply(); }

    std::vector<Step> steps; // NOLINT(misc-non-private-member-variables-in-classes)
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

// Calls the FUSE callbacks the way libfuse does, without a mount.
class CallbackFileSystem : public RemoteFileSystem {
public:
    CallbackFileSystem()
        : RemoteFileSystem("/tmp/mnt_flush_times_order")
    {
    }

    void Forget(fuse_req_t request, fuse_ino_t inode, std::uint64_t nlookup) { _forget(request, inode, nlookup); }
    void ForgetMulti(fuse_req_t request, std::size_t count, fuse_forget_data* forgets) { _forgetMulti(request, count, forgets); }
};

fuse_req_t FakeRequest()
{
    return reinterpret_cast<fuse_req_t>(std::uintptr_t { 0x10 }); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}

bool FlushedBeforeForget(const std::vector<Step>& steps)
{
    bool flushed = false;
    for (const Step step : steps) {
        if (step == Step::FlushTimes) {
            flushed = true;
        }
        if (step == Step::Forget) {
            return flushed;
        }
    }
    return false;
}

} // namespace

// Regression: times the kernel's writeback cache set just before it forgot a
// file were sent after the forget. The server freed the inode on the forget,
// then set the times through the freed Leaf and crashed (xfstests generic/006).
TEST(FlushTimesOrderTest, TimesGoBeforeForget)
{
    FastTransport::FileSystem::FileTree tree("/tmp/test_flush_times_order", "/tmp/test_flush_times_order/cache");
    const auto& first = tree.GetRoot().AddChild("first", std::filesystem::file_type::regular, 0);
    const auto& second = tree.GetRoot().AddChild("second", std::filesystem::file_type::regular, 0);
    const auto firstInode = reinterpret_cast<fuse_ino_t>(&first); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    const auto secondInode = reinterpret_cast<fuse_ino_t>(&second); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)

    RecordingScheduler scheduler;
    RemoteFileSystem::scheduler = &scheduler;
    CallbackFileSystem filesystem;

    filesystem.Forget(FakeRequest(), firstInode, 1);
    FUSE_UNTRACK(FakeRequest());
    EXPECT_TRUE(FlushedBeforeForget(scheduler.steps));

    scheduler.steps.clear();
    fuse_forget_data forgets[] = { { .ino = firstInode, .nlookup = 1 }, { .ino = secondInode, .nlookup = 2 } }; // NOLINT(cppcoreguidelines-avoid-c-arrays, hicpp-avoid-c-arrays, modernize-avoid-c-arrays)
    filesystem.ForgetMulti(FakeRequest(), 2, forgets); // NOLINT(cppcoreguidelines-pro-bounds-array-to-pointer-decay, hicpp-no-array-decay)
    FUSE_UNTRACK(FakeRequest());
    EXPECT_TRUE(FlushedBeforeForget(scheduler.steps));

    RemoteFileSystem::scheduler = nullptr;
}

// Regression: the kernel's writeback cache writes the times of an unlinked
// file back after the unlink. The client queued them for the server, which
// had no path left for the file and failed utimensat with ENOENT (about 42
// thousand times in xfstests basic.list).
TEST(FlushTimesOrderTest, TimesOfAnUnlinkedFileStayOnTheClient)
{
    constexpr std::uint64_t ServerInode = 78;
    FastTransport::FileSystem::FileTree tree("/tmp/test_flush_times_unlinked", "/tmp/test_flush_times_unlinked/cache");
    auto& leaf = tree.GetRoot().AddOrReplaceChild("file", std::filesystem::file_type::regular, 0, ServerInode);
    const auto keep = leaf.shared_from_this();
    const timespec mtime { .tv_sec = 100, .tv_nsec = 0 };

    leaf.Client().SetTimesLocally(nullptr, &mtime, mtime);
    EXPECT_TRUE(tree.GetClientSession().HasPendingTimes());
    EXPECT_EQ(tree.GetClientSession().TakePendingTimes().size(), 1U);
    (void)leaf.Client().TakePendingTimes();

    tree.GetRoot().RemoveChild("file");
    EXPECT_TRUE(keep->IsDetached());
    keep->Client().SetTimesLocally(nullptr, &mtime, mtime);
    EXPECT_FALSE(tree.GetClientSession().HasPendingTimes());
    EXPECT_TRUE(tree.GetClientSession().TakePendingTimes().empty());
}
