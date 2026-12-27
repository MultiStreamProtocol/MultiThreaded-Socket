#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <string>
#include <unistd.h>

#include "FileCache/EvictLeafBlockJob.hpp"
#include "ITaskScheduler.hpp"
#include "NativeFile.hpp"
#include "Packet.hpp"
#include "PiecesStatus.hpp"

namespace {

using FastTransport::FileCache::EvictLeafBlockJob;
using FastTransport::FileSystem::NativeFile;
using FastTransport::FileSystem::PiecesStatus;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::Packet;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class CountingScheduler : public FastTransport::TaskQueue::ITaskScheduler {
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& /*job*/) override { _scheduled++; }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>&& /*job*/) override { }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }

    [[nodiscard]] int Scheduled() const { return _scheduled; }

private:
    int _scheduled = 0;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

} // namespace

// FreeData with size 0 means "incomplete block: only free the packets". The
// job wrote 0 bytes, which NativeFile::Write reports as success, and marked the
// block OnDisk, so later reads served zeros or stale bytes from the cache file.
TEST(EvictLeafBlockJobTest, ZeroSizeDoesNotMarkBlockOnDisk)
{
    const auto path = std::filesystem::temp_directory_path() / ("evict_leaf_block_job_test_" + std::to_string(::getpid()) + ".bin");
    const auto file = std::make_shared<NativeFile>(path);
    file->Create();
    ASSERT_TRUE(file->IsOpened());

    IPacket::List data;
    auto packet = std::make_unique<Packet>(1500);
    std::array<std::byte, 1300> payload {};
    packet->SetPayload(payload);
    data.push_back(std::move(packet));

    EvictLeafBlockJob job(std::move(data), 0, 0, 0, std::make_shared<PiecesStatus>(1), file);
    CountingScheduler scheduler;
    const auto freed = job.ExecuteDisk(scheduler, {});

    EXPECT_EQ(scheduler.Scheduled(), 0); // no SetPieceOnDiskJob
    EXPECT_EQ(freed.size(), 1U); // the packet is still freed

    std::filesystem::remove(path);
}

#endif
