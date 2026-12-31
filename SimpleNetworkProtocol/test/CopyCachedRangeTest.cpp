#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <span>
#include <stop_token>
#include <string>
#include <sys/types.h>

#include "FileCache/FuseReadFileJob.hpp"
#include "FileSystem/CopyCachedRangeJob.hpp"
#include "FileSystem/RequestCopyRangeJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"
#include "MetadataCacheFixture.hpp"
#include "PayloadParts.hpp"
#include "RemoteFileHandle.hpp"
#include "SendPool.hpp"
#include "TestPacketSize.hpp"
#include "UDPQueue.hpp"

// A copy between two files of the mount: the client writes the bytes itself if it has them.

namespace {

using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::SendPool;
using FastTransport::TaskQueue::CopyCachedRangeJob;
using FastTransport::TaskQueue::RangeCopy;
using FastTransport::TaskQueue::RequestCopyRangeJob;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::Test::Attributes;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;

constexpr std::size_t FreePackets = 200;

class CopyCachedRangeTest : public MetadataCacheTest {
protected:
    void SetUp() override
    {
        std::filesystem::create_directories(tree.GetCache().GetCacheFolder());
        pool->GiveBack(FastTransport::Test::CreateBuffers(FreePackets));
    }
    void TearDown() override { std::filesystem::remove_all(tree.GetCache().GetCacheFolder()); }

    Leaf& AddFile(const std::string& name, off_t size) { return AddKnown(name, std::filesystem::file_type::regular, Attributes(FileMode, size, 1)); }

    void Write(Leaf& leaf, off_t offset, const std::string& data)
    {
        FastTransport::Protocol::PayloadParts parts;
        parts.Add(std::as_bytes(std::span(data)));
        EXPECT_TRUE(tree.GetCache().ApplyWriteToCache(leaf, offset, parts).freePackets.empty());
    }

    std::unique_ptr<CopyCachedRangeJob> MakeCopy(const Leaf& from, off_t fromOffset, const Leaf& target, off_t targetOffset, std::size_t length)
    {
        const std::size_t count = RequestWriteJob::PacketsFor(length, pool->GetPayloadSize());
        return std::make_unique<CopyCachedRangeJob>(std::make_unique<RangeCopy>(session.NewRequest(),
            RangeCopy::Place { .inode = InodeOf(from), .file = RemoteFileId::Invalid, .offset = fromOffset },
            RangeCopy::Place { .inode = InodeOf(target), .file = RemoteFileId::Invalid, .offset = targetOffset }, length,
            pool, pool->Take({}, count, count, 0, {})));
    }

    // Returns the request it led to.
    std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob> Copy(const Leaf& from, off_t fromOffset, const Leaf& target, off_t targetOffset, std::size_t length)
    {
        MakeCopy(from, fromOffset, target, targetOffset, length)->ExecuteCachedTree(scheduler, {}, tree);
        (void)scheduler.RunDiskJobs();
        auto requests = scheduler.TakeRequests();
        EXPECT_EQ(requests.size(), 1U);
        return requests.empty() ? nullptr : std::move(requests.front());
    }

    // The copy is confirmed at once, and the client has the bytes there.
    void ExpectCopied(const Leaf& from, off_t fromOffset, Leaf& target, off_t targetOffset, const std::string& expected)
    {
        const auto request = Copy(from, fromOffset, target, targetOffset, expected.size());
        ASSERT_NE(dynamic_cast<RequestWriteJob*>(request.get()), nullptr) << "it waits for the server";
        const int before = session.Replies();
        EXPECT_TRUE(SendAs(++lastId, *request));
        EXPECT_EQ(session.Replies(), before + 1);
        EXPECT_EQ(session.LastError(), 0);
        scheduler.RunCacheTreeJobs(tree);
        FastTransport::FileCache::FuseReadFileJob(session.NewRequest(), InodeOf(target), expected.size(), targetOffset, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
        (void)scheduler.RunDiskJobs();
        ASSERT_EQ(session.Replies(), before + 2);
        EXPECT_TRUE(session.LastReplyText() == expected);
    }

    std::shared_ptr<SendPool> pool = std::make_shared<SendPool>(); // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::uint64_t lastId = 100; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

TEST_F(CopyCachedRangeTest, CachedBytesAreWrittenByTheClient)
{
    constexpr off_t Size = 3 * Leaf::BlockSize;
    auto& source = AddFile("source", 0);
    auto& target = AddFile("target", 0);
    Write(source, 0, std::string(1000, 'a') + std::string(2000, 'b'));
    ExpectCopied(source, 500, target, 100, std::string(500, 'a') + std::string(1500, 'b'));

    // Zeros after a truncate, whole blocks and a part of one.
    EXPECT_TRUE(tree.GetCache().TruncateData(source, static_cast<std::uintmax_t>(Size)).empty());
    ExpectCopied(source, 2990, target, 0, std::string(10, 'b') + std::string(1000, '\0'));
    ExpectCopied(source, Leaf::BlockSize - 100, target, 50, std::string(200, '\0'));
}

// One block in memory, as it came from the server, and the other in the cache file.
TEST_F(CopyCachedRangeTest, FromMemoryAndTheCacheFile)
{
    constexpr std::size_t Part = 5000;
    for (const std::size_t inMemory : { std::size_t { 0 }, std::size_t { 1 } }) {
        auto& source = AddFile("source" + std::to_string(inMemory), 2 * Leaf::BlockSize);
        auto& target = AddFile("target" + std::to_string(inMemory), 0);
        ReceiveBlock(source, inMemory, false);
        Write(source, static_cast<off_t>(1 - inMemory) * Leaf::BlockSize, std::string(static_cast<std::size_t>(Leaf::BlockSize), 'w'));
        const std::string fetched(Part, static_cast<char>(FetchedByte));
        const std::string written(Part, 'w');
        ExpectCopied(source, Leaf::BlockSize - static_cast<off_t>(Part), target, 10, inMemory == 0 ? fetched + written : written + fetched);
    }
}

TEST_F(CopyCachedRangeTest, TheServerCopiesWhatIsNotCached)
{
    const auto& source = AddFile("source", 5000);
    const auto& target = AddFile("target", 0);
    const auto first = Copy(source, 0, target, 0, 1000);
    EXPECT_NE(dynamic_cast<RequestCopyRangeJob*>(first.get()), nullptr);
    const auto second = Copy(source, 5000, target, 0, 1000);
    EXPECT_NE(dynamic_cast<RequestCopyRangeJob*>(second.get()), nullptr) << "past the end the client knows";
    EXPECT_EQ(session.Replies(), 0);
    EXPECT_EQ(pool->CountFree(), FreePackets);
}

// The client ends before the job ran, or before the bytes were read.
TEST_F(CopyCachedRangeTest, EndOfTheClientFailsTheCopy)
{
    auto& source = AddFile("source", 0);
    const auto& target = AddFile("target", 0);
    Write(source, 0, std::string(1000, 'a'));
    MakeCopy(source, 0, target, 0, 1000).reset();
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), -EIO);
    const std::stop_source stop;
    stop.request_stop();
    MakeCopy(source, 0, target, 0, 1000)->ExecuteCachedTree(scheduler, stop.get_token(), tree);
    EXPECT_EQ(session.Replies(), 2);
    EXPECT_EQ(session.LastError(), -EIO);
    EXPECT_EQ(pool->CountFree(), FreePackets);
}

#endif // __linux__
