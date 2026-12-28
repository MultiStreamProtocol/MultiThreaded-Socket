#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <sys/types.h>
#include <utility>
#include <vector>

#include <fuse3/fuse_lowlevel.h>

#include "CacheTreeJob.hpp"
#include "FileCache/ReadReplyJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPendingJob.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "Packet.hpp"
#include "PieceStatus.hpp"
#include "RemoteFileHandle.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::IPendingJob;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::Packet;
using FastTransport::TaskQueue::CacheTreeJob;
using FastTransport::TaskQueue::ResponseReadFileInJob;

// Collects cache-tree jobs so the test can run them on the tree in order.
// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class RecordingClientScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& /*job*/) override { }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<CacheTreeJob>&& job) override { cacheTreeJobs.push_back(std::move(job)); }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }
    void ScheduleReadReply(std::unique_ptr<FastTransport::FileCache::ReadReplyJob>&& job) override { job->Reply(); }

    void RunCacheTreeJobs(FileTree& tree)
    {
        const std::stop_source stopSource;
        while (!cacheTreeJobs.empty()) {
            auto job = std::move(cacheTreeJobs.front());
            cacheTreeJobs.erase(cacheTreeJobs.begin());
            job->ExecuteCachedTree(*this, stopSource.get_token(), tree);
        }
    }

private:
    std::vector<std::unique_ptr<CacheTreeJob>> cacheTreeJobs;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

constexpr auto FetchHandle = static_cast<RemoteFileId>(7); // handle the failed block fetch used
constexpr auto OtherHandle = static_cast<RemoteFileId>(8);

struct PendingJobState {
    int executed = 0;
    int cancelled = 0;
    int failedError = 0;
    off_t eofOffset = -1;
} __attribute__((aligned(32)));

class RecordingPendingJob : public IPendingJob {
public:
    RecordingPendingJob(PendingJobState& state, RemoteFileId remoteFile)
        : _state(state)
        , _remoteFile(remoteFile)
    {
    }

    void Execute() override { _state.executed++; }
    void Cancel() override { _state.cancelled++; }
    void Fail(int error) override { _state.failedError = error; }
    void Eof(off_t eofOffset) override { _state.eofOffset = eofOffset; }
    [[nodiscard]] RemoteFileId GetRemoteFile() const override { return _remoteFile; }

private:
    PendingJobState& _state; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    RemoteFileId _remoteFile;
};

IPacket::List MakeFreePackets(int count)
{
    IPacket::List packets;
    for (int i = 0; i < count; i++) {
        auto packet = std::make_unique<Packet>(1500);
        std::array<std::byte, 1000> payload {};
        packet->SetPayload(payload);
        packets.push_back(std::move(packet));
    }
    return packets;
}

// Same layout ResponseReadFileJob writes after the message type. An error
// reply ends with the error; a successful one carries the data after it, and
// at EOF that data is empty.
MessageReader EncodeReadReply(const Leaf& leaf, off_t offset, int error, bool withEmptyData)
{
    MessageWriter writer(MakeFreePackets(2));
    writer << static_cast<fuse_req_t>(nullptr); // block fetch / prefetch: no FUSE request attached
    writer << static_cast<fuse_ino_t>(reinterpret_cast<std::uintptr_t>(&leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    writer << static_cast<size_t>(Leaf::BlockSize);
    writer << offset;
    writer << static_cast<off_t>(0);
    writer << FetchHandle;
    writer << error;
    if (withEmptyData) {
        writer << IPacket::List {};
    }
    return MessageReader(writer.GetWritedPackets());
}

void RunReadReply(FileTree& tree, Leaf& leaf, size_t blockIndex, int error, RecordingClientScheduler& scheduler)
{
    auto job = std::make_unique<ResponseReadFileInJob>();
    job->InitReader(EncodeReadReply(leaf, static_cast<off_t>(blockIndex * Leaf::BlockSize), error, error == 0));
    const std::stop_source stopSource;
    job->ExecuteResponse(scheduler, stopSource.get_token(), tree);
    scheduler.RunCacheTreeJobs(tree);
}

} // namespace

// A block fetch (request == nullptr) answered with an error used to be dropped:
// the block stayed InFlight and the FUSE reads waiting on it were never woken,
// so every later read of that block hung forever. The typical trigger is EBADF:
// the file was closed while its prefetches were still in flight, and the server
// released the handle before serving them. A waiting reader holds its own valid
// handle, so on EBADF it must retry.
TEST(ReadBlockErrorTest, StaleHandleErrorRetriesWaitingReadsWithAnotherHandle)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3 * Leaf::BlockSize);
    constexpr size_t BlockIndex = 1;

    ASSERT_TRUE(leaf.Blocks().SetInFlight(BlockIndex));
    PendingJobState state;
    leaf.Blocks().AddPendingJob(BlockIndex, std::make_unique<RecordingPendingJob>(state, OtherHandle));

    RecordingClientScheduler scheduler;
    RunReadReply(tree, leaf, BlockIndex, EBADF, scheduler);

    EXPECT_EQ(leaf.Blocks().GetStatus(BlockIndex), PieceStatus::NotFound);
    EXPECT_EQ(state.executed, 1);
    EXPECT_EQ(state.failedError, 0);
    EXPECT_TRUE(leaf.Blocks().TakePendingJobs(BlockIndex).empty());
}

// Any other error is not going to go away on retry: the waiting reads must be
// answered with it instead of hanging.
TEST(ReadBlockErrorTest, ReadErrorFailsWaitingReads)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3 * Leaf::BlockSize);
    constexpr size_t BlockIndex = 2;

    ASSERT_TRUE(leaf.Blocks().SetInFlight(BlockIndex));
    PendingJobState state;
    leaf.Blocks().AddPendingJob(BlockIndex, std::make_unique<RecordingPendingJob>(state, FetchHandle));

    RecordingClientScheduler scheduler;
    RunReadReply(tree, leaf, BlockIndex, EIO, scheduler);

    EXPECT_EQ(leaf.Blocks().GetStatus(BlockIndex), PieceStatus::NotFound);
    EXPECT_EQ(state.executed, 0);
    EXPECT_EQ(state.failedError, EIO);
    EXPECT_TRUE(leaf.Blocks().TakePendingJobs(BlockIndex).empty());
}

// A waiting read whose handle is the one the server just refused would fetch
// the block with that same handle again, get EBADF again and retry without end
// (e.g. the server lost the handle after a restart). It must be answered with
// EBADF instead.
TEST(ReadBlockErrorTest, StaleHandleErrorFailsReadsUsingThatHandle)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3 * Leaf::BlockSize);
    constexpr size_t BlockIndex = 1;

    ASSERT_TRUE(leaf.Blocks().SetInFlight(BlockIndex));
    PendingJobState sameHandle;
    PendingJobState otherHandle;
    leaf.Blocks().AddPendingJob(BlockIndex, std::make_unique<RecordingPendingJob>(sameHandle, FetchHandle));
    leaf.Blocks().AddPendingJob(BlockIndex, std::make_unique<RecordingPendingJob>(otherHandle, OtherHandle));

    RecordingClientScheduler scheduler;
    RunReadReply(tree, leaf, BlockIndex, EBADF, scheduler);

    EXPECT_EQ(sameHandle.executed, 0);
    EXPECT_EQ(sameHandle.failedError, EBADF);
    EXPECT_EQ(otherHandle.executed, 1);
    EXPECT_EQ(otherHandle.failedError, 0);
}

// The block starts at or past the server's EOF (the file shrank since the
// client learned its size): the server replies with 0 bytes. The waiting reads
// must be told where the file ends, so they can return what lies before it,
// instead of re-running (and fetching the same empty block forever) or failing
// with EIO. The block is not cached: nothing was received for it.
TEST(ReadBlockErrorTest, EofReplyEndsWaitingReadsAtEof)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3 * Leaf::BlockSize);
    constexpr size_t BlockIndex = 2;

    ASSERT_TRUE(leaf.Blocks().SetInFlight(BlockIndex));
    PendingJobState state;
    leaf.Blocks().AddPendingJob(BlockIndex, std::make_unique<RecordingPendingJob>(state, FetchHandle));

    RecordingClientScheduler scheduler;
    RunReadReply(tree, leaf, BlockIndex, 0, scheduler);

    EXPECT_EQ(leaf.Blocks().GetStatus(BlockIndex), PieceStatus::NotFound);
    EXPECT_EQ(state.executed, 0);
    EXPECT_EQ(state.failedError, 0);
    EXPECT_EQ(state.eofOffset, static_cast<off_t>(BlockIndex * Leaf::BlockSize));
    EXPECT_TRUE(leaf.Blocks().TakePendingJobs(BlockIndex).empty());
}

// An open the server refused gives its error to every read through that handle.
// A read through another handle, which the server did open, must not get it.
TEST(ReadBlockErrorTest, RefusedOpenDoesNotFailReadsOfAnotherHandle)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 3 * Leaf::BlockSize);
    constexpr size_t BlockIndex = 1;

    ASSERT_TRUE(leaf.Blocks().SetInFlight(BlockIndex));
    PendingJobState refused;
    PendingJobState opened;
    leaf.Blocks().AddPendingJob(BlockIndex, std::make_unique<RecordingPendingJob>(refused, FetchHandle));
    leaf.Blocks().AddPendingJob(BlockIndex, std::make_unique<RecordingPendingJob>(opened, OtherHandle));

    RecordingClientScheduler scheduler;
    RunReadReply(tree, leaf, BlockIndex, EACCES, scheduler);

    EXPECT_EQ(refused.failedError, EACCES);
    EXPECT_EQ(opened.failedError, 0);
    EXPECT_EQ(opened.executed, 1);
}

#endif
