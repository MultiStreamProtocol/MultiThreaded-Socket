#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/types.h>

#include "FileSystem/NotifyInvalEntryJob.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "Packet.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::Packet;
using FastTransport::TaskQueue::ITaskScheduler;
using FastTransport::TaskQueue::NotifyInvalEntryJob;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class StubScheduler : public ITaskScheduler {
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

// `serverInode` 0: there is nothing at the name anymore.
FastTransport::Protocol::MessageReader EncodeEntry(std::uint64_t parentServerInode, const std::string& name, std::uint64_t serverInode, off_t size, bool isDir)
{
    constexpr int PacketCount = 4;
    MessageWriter writer(MakeFreePackets(PacketCount));
    writer << parentServerInode << name << (serverInode != 0);
    if (serverInode != 0) {
        const auto attr = FastTransport::Test::Attributes(isDir ? FastTransport::Test::DirectoryMode : FastTransport::Test::FileMode, size, 1);
        writer << 0 << serverInode << attr.st_mode << attr.st_nlink << attr.st_size << attr.st_uid << attr.st_gid << attr.st_mtim << attr.st_atim << attr.st_ctim << attr.st_rdev;
        writer << true << std::string();
    }
    return FastTransport::Protocol::MessageReader(writer.GetWritedPackets());
}

TEST(NotifyInvalEntryJobTest, CreateAddsChildToFileTree)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& root = tree.GetRoot();
    const Leaf& parentDir = root.AddChild("parentDir", std::filesystem::file_type::directory, 0);
    const std::uint64_t parentServerInode = parentDir.GetServerInode();
    constexpr std::uint64_t NewServerInode = 12345;

    auto job = std::make_unique<NotifyInvalEntryJob>();
    job->InitReader(EncodeEntry(parentServerInode, "newfile", NewServerInode, 100, false));

    StubScheduler scheduler;
    const std::stop_source stopSource;
    job->ExecuteResponse(scheduler, stopSource.get_token(), tree);

    const auto& children = parentDir.GetChildren();
    EXPECT_EQ(children.count("newfile"), 1U);
    const Leaf& newLeaf = *children.at("newfile");
    EXPECT_EQ(newLeaf.GetType(), std::filesystem::file_type::regular);
    EXPECT_EQ(newLeaf.GetSize(), 100U);
    EXPECT_EQ(newLeaf.GetServerInode(), NewServerInode);
}

TEST(NotifyInvalEntryJobTest, DeleteRemovesChildFromFileTree)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& root = tree.GetRoot();
    Leaf& parentDir = root.AddChild("parentDir", std::filesystem::file_type::directory, 0);
    parentDir.AddChild("existingfile", std::filesystem::file_type::regular, 200);
    const std::uint64_t parentServerInode = parentDir.GetServerInode();

    auto job = std::make_unique<NotifyInvalEntryJob>();
    job->InitReader(EncodeEntry(parentServerInode, "existingfile", 0, 0, false));

    StubScheduler scheduler;
    const std::stop_source stopSource;
    job->ExecuteResponse(scheduler, stopSource.get_token(), tree);

    EXPECT_EQ(parentDir.GetChildren().count("existingfile"), 0U);
}

TEST(NotifyInvalEntryJobTest, CreateDirectoryAddsDirectoryLeaf)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& root = tree.GetRoot();
    const Leaf& parentDir = root.AddChild("parentDir", std::filesystem::file_type::directory, 0);
    const std::uint64_t parentServerInode = parentDir.GetServerInode();
    constexpr std::uint64_t NewDirServerInode = 99999;

    auto job = std::make_unique<NotifyInvalEntryJob>();
    job->InitReader(EncodeEntry(parentServerInode, "newdir", NewDirServerInode, 0, true));

    StubScheduler scheduler;
    const std::stop_source stopSource;
    job->ExecuteResponse(scheduler, stopSource.get_token(), tree);

    const auto& children = parentDir.GetChildren();
    EXPECT_EQ(children.count("newdir"), 1U);
    EXPECT_EQ(children.at("newdir")->GetType(), std::filesystem::file_type::directory);
    EXPECT_EQ(children.at("newdir")->GetServerInode(), NewDirServerInode);
}

// Regression: a Created event for a name whose client Leaf still exists
// (file deleted and recreated on the server before the client dropped it)
// used to re-point the existing Leaf at the new server inode. Kernel forgets
// for the old client inode were then released on the new server Leaf and its
// nlookup underflowed. The stale Leaf must keep its server inode and a fresh
// Leaf must take over the name.
TEST(NotifyInvalEntryJobTest, CreateOverExistingNameWithNewServerInodeReplacesLeaf)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    Leaf& root = tree.GetRoot();
    Leaf& parentDir = root.AddChild("parentDir", std::filesystem::file_type::directory, 0);
    const std::uint64_t parentServerInode = parentDir.GetServerInode();
    constexpr std::uint64_t OldServerInode = 1111;
    constexpr std::uint64_t NewServerInode = 2222;

    const Leaf& stale = parentDir.AddOrReplaceChild("file", std::filesystem::file_type::regular, 1, OldServerInode);
    stale.AddRef(); // kernel still references the old client inode
    const auto stalePin = stale.shared_from_this();

    auto job = std::make_unique<NotifyInvalEntryJob>();
    job->InitReader(EncodeEntry(parentServerInode, "file", NewServerInode, 2, false));
    StubScheduler scheduler;
    const std::stop_source stopSource;
    job->ExecuteResponse(scheduler, stopSource.get_token(), tree);

    const auto fresh = parentDir.FindChild("file");
    ASSERT_NE(fresh, nullptr);
    EXPECT_NE(fresh.get(), &stale);
    EXPECT_EQ(fresh->GetServerInode(), NewServerInode);
    EXPECT_EQ(stale.GetServerInode(), OldServerInode);
    EXPECT_EQ(tree.FindLeafByServerInode(NewServerInode), fresh);

    stale.ReleaseRef();
}

} // namespace

#endif // __linux__
