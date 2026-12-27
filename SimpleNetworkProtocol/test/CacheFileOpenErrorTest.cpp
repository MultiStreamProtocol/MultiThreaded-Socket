#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <string>
#include <unistd.h>
#include <utility>

#include "FileCache/FileCache.hpp"
#include "FileCache/WriteFileCacheJob.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "NativeFile.hpp"
#include "Packet.hpp"
#include "PieceStatus.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::FileSystem::FileCache::FileCache;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::Packet;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class StubScheduler : public FastTransport::TaskQueue::ITaskScheduler {
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& /*job*/) override { }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>&& /*job*/) override { }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

std::filesystem::path TempPath(const std::string& name)
{
    return std::filesystem::temp_directory_path() / ("cache_file_open_error_test_" + std::to_string(::getpid())) / name;
}

IPacket::List MakePackets(size_t count)
{
    IPacket::List packets;
    for (size_t i = 0; i < count; i++) {
        auto packet = std::make_unique<Packet>(1500);
        std::array<std::byte, 1300> payload {};
        packet->SetPayload(payload);
        packets.push_back(std::move(packet));
    }
    return packets;
}

} // namespace

// FileCache::GetFile cached the NativeFile even when creating the cache file
// failed (no space, no inodes, bad permissions; here: missing folder). Every
// later write for that path then went to fd -1 until the LRU dropped it. A
// failed open must not be cached, so a later call can succeed.
TEST(CacheFileOpenErrorTest, FailedOpenIsNotCached)
{
    const auto folder = TempPath("");
    std::filesystem::remove_all(folder);
    const auto path = folder / "file";

    FileCache cache;
    EXPECT_EQ(cache.GetFile(path), nullptr);

    std::filesystem::create_directories(folder);
    const auto file = cache.GetFile(path);
    ASSERT_NE(file, nullptr);
    EXPECT_TRUE(file->IsOpened());

    std::filesystem::remove_all(folder);
}

// When the cache file cannot be opened, the evicted block is not written and
// must stay NotFound (it is fetched again), without dereferencing a null file.
TEST(CacheFileOpenErrorTest, WriteWithoutCacheFileLeavesBlockNotFound)
{
    const auto folder = TempPath("missing");
    std::filesystem::remove_all(folder.parent_path());

    FileTree tree("/tmp/test", std::filesystem::path(folder));
    Leaf& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, Leaf::BlockSize);
    const auto inode = static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(&leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)

    StubScheduler scheduler;
    ASSERT_TRUE(leaf.Blocks().AddData(0, 1300, MakePackets(1)).empty());
    auto evicted = leaf.Blocks().ExtractBlock(0);
    FastTransport::FileCache::WriteFileCacheJob job(inode, 1300, 0, std::move(evicted.data), nullptr, evicted.eviction);
    const std::stop_source stopSource;
    job.ExecuteCachedTree(scheduler, stopSource.get_token(), tree);

    EXPECT_EQ(leaf.Blocks().GetStatus(0), PieceStatus::NotFound);
    EXPECT_FALSE(leaf.Blocks().FinishEviction(0, evicted.eviction)) << "the job got to the file";
}

#endif
