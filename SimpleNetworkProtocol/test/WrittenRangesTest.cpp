#include "ByteRanges.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <random>
#include <span>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileCache/ApplyBlockCacheJob.hpp"
#include "FileCache/ApplyWriteToCacheJob.hpp"
#include "FileCache/EofBlockCacheJob.hpp"
#include "FileCache/WriteFileCacheJob.hpp"
#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPacket.hpp"
#include "IPendingJob.hpp"
#include "Leaf.hpp"
#include "Packet.hpp"
#include "PieceStatus.hpp"
#include "RemoteFileHandle.hpp"
#include "SharedData.hpp"

// What the client wrote is in its cache file, and it knows which bytes are good there.

namespace {

using FastTransport::FileSystem::ByteRanges;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::CacheTreeJob;

constexpr off_t Block = Leaf::BlockSize;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class CacheScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& job) override { job->Accept(*this, std::move(job)); }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<CacheTreeJob>&& job) override { _jobs.push_back(std::move(job)); }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }

    void RunAll(FileTree& tree)
    {
        while (!_jobs.empty()) {
            const auto job = std::move(_jobs.front());
            _jobs.pop_front();
            job->ExecuteCachedTree(*this, {}, tree);
        }
    }

private:
    std::deque<std::unique_ptr<CacheTreeJob>> _jobs;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

IPacket::List ToPackets(const std::string& bytes)
{
    constexpr std::size_t Payload = 1300;
    IPacket::List packets;
    std::string rest = bytes;
    for (std::size_t offset = 0; offset < bytes.size(); offset += Payload) {
        auto packet = std::make_unique<FastTransport::Protocol::Packet>(1500);
        packet->SetPayload(std::as_writable_bytes(std::span(rest).subspan(offset, std::min(Payload, bytes.size() - offset))));
        packets.push_back(std::move(packet));
    }
    return packets;
}

// Tells how a read that waited for a block went on.
class WaitingRead : public FastTransport::FileSystem::IPendingJob {
public:
    explicit WaitingRead(std::string& result)
        : _result(result)
    {
    }
    void Execute() override { _result = "again"; }
    void ExecuteNow(FileTree& /*tree*/) override { _result = "now"; }
    void Cancel() override { _result = "cancel"; }
    void Fail(int /*error*/) override { _result = "fail"; }
    void Eof(off_t eofOffset) override { _result = "end " + std::to_string(eofOffset); }
    [[nodiscard]] FastTransport::FileSystem::RemoteFileId GetRemoteFile() const override { return FastTransport::FileSystem::RemoteFileId::Invalid; }

private:
    std::string& _result; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
};

std::filesystem::path MakeFolder()
{
    std::string name = std::filesystem::temp_directory_path() / "written_ranges_XXXXXX";
    return mkdtemp(name.data());
}

// One file of the client, its server, and what the client has to see.
class WrittenRangesTest : public testing::Test {
protected:
    void TearDown() override { std::filesystem::remove_all(folder); }

    void Start(const std::string& content)
    {
        server = content;
        expected = content;
        leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, content.size()).shared_from_this();
        inode = reinterpret_cast<std::uint64_t>(leaf.get()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }

    void Write(off_t offset, const std::string& data)
    {
        const auto end = static_cast<std::size_t>(offset) + data.size();
        expected.resize(std::max(expected.size(), end));
        expected.replace(static_cast<std::size_t>(offset), data.size(), data);
        const auto bytes = std::as_bytes(std::span(data));
        FastTransport::TaskQueue::ApplyWriteToCacheJob(leaf, inode, offset, FastTransport::Test::MakeSharedData(bytes), nullptr).ExecuteCachedTree(scheduler, {}, tree);
        requests.emplace_back([this, offset, data, end] {
            server.resize(std::max(server.size(), end));
            server.replace(static_cast<std::size_t>(offset), data.size(), data);
            answers.emplace_back([this, offset, data] { (void)tree.FinishWrite(inode, offset, data.size(), false, leaf->GetSize()); });
        });
    }
    void Truncate(std::size_t size)
    {
        expected.resize(size);
        (void)tree.TruncateData(inode, size);
        requests.emplace_back([this, size] { server.resize(size); });
    }
    bool Fetch(std::size_t block)
    {
        if (!leaf->SetInFlight(block)) {
            return false;
        }
        requests.emplace_back([this, block] {
            const auto offset = block * static_cast<std::size_t>(Block);
            const std::string data = offset < server.size() ? server.substr(offset, static_cast<std::size_t>(Block)) : std::string();
            answers.emplace_back([this, offset, data] {
                if (data.empty()) {
                    FastTransport::TaskQueue::EofBlockCacheJob(nullptr, inode, static_cast<off_t>(offset), 0).ExecuteCachedTree(scheduler, {}, tree);
                } else {
                    FastTransport::TaskQueue::ApplyBlockCacheJob(nullptr, inode, static_cast<std::size_t>(Block), static_cast<off_t>(offset), 0, ToPackets(data)).ExecuteCachedTree(scheduler, {}, tree);
                }
            });
        });
        return true;
    }
    // The server does the oldest request; its answer arrives.
    void Serve() { RunFirst(requests); }
    void Answer() { RunFirst(answers); }
    void Drain()
    {
        while (!requests.empty() || !answers.empty()) {
            Serve();
            Answer();
        }
        scheduler.RunAll(tree);
    }
    void MoveOneBlockToDisk()
    {
        auto [evicted, offset, size, data, owner, eviction] = tree.GetFreeData(FileTree::ShardForInode(inode));
        if (!data.empty()) {
            scheduler.Schedule(std::make_unique<FastTransport::FileCache::WriteFileCacheJob>(evicted, size, offset, std::move(data), std::move(owner), eviction));
        }
    }

    [[nodiscard]] std::string ReadDisk(off_t offset, std::size_t size) const
    {
        std::string bytes(size, '\0');
        const int file = open((folder / leaf->GetCachePath()).c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        const ssize_t count = pread(file, bytes.data(), size, offset);
        close(file);
        bytes.resize(static_cast<std::size_t>(std::max<ssize_t>(count, 0)));
        return bytes;
    }
    // The cache has these bytes, and they are right.
    [[nodiscard]] testing::AssertionResult Has(off_t offset, std::size_t size) const
    {
        const std::string right = expected.substr(static_cast<std::size_t>(offset), size);
        std::string bytes;
        for (const auto& span : tree.GetData(inode, offset, size).spans) {
            bytes.append(reinterpret_cast<const char*>(span.data), span.size); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        }
        if (!right.starts_with(bytes)) {
            return testing::AssertionFailure() << "wrong bytes in memory";
        }
        if (bytes.size() == size) {
            return testing::AssertionSuccess();
        }
        if (!leaf->IsOnDisk(offset, size)) {
            return testing::AssertionFailure() << "not cached";
        }
        return ReadDisk(offset, size) == right ? testing::AssertionSuccess() : testing::AssertionFailure() << "wrong bytes on disk";
    }

    std::filesystem::path folder = MakeFolder(); // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    FileTree tree { "/", std::filesystem::path(folder) }; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    CacheScheduler scheduler; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::shared_ptr<Leaf> leaf; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::uint64_t inode = 0; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::string server; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::string expected; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::deque<std::function<void()>> requests; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::deque<std::function<void()>> answers; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)

private:
    static void RunFirst(std::deque<std::function<void()>>& steps)
    {
        if (!steps.empty()) {
            const auto step = std::move(steps.front());
            steps.pop_front();
            step();
        }
    }
};

} // namespace

TEST(ByteRangesTest, AgreesWithASetOfBytes)
{
    constexpr off_t Size = 60;
    std::mt19937 random(5); // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed)
    for (int round = 0; round < 200; ++round) {
        ByteRanges ranges;
        std::string bytes(Size, '.');
        for (int step = 0; step < 12; ++step) {
            const auto begin = static_cast<off_t>(random() % Size);
            const off_t end = std::min<off_t>(Size, begin + static_cast<off_t>(random() % 12));
            if (random() % 5 == 0) {
                ranges.Cut(begin);
                std::fill(bytes.begin() + begin, bytes.end(), '.');
            } else {
                ranges.Add(begin, end);
                std::fill(bytes.begin() + begin, bytes.begin() + end, 'x');
            }
            const auto from = static_cast<off_t>(random() % Size);
            const off_t until = std::min<off_t>(Size, from + static_cast<off_t>(random() % 20));
            const std::string part = bytes.substr(static_cast<std::size_t>(from), static_cast<std::size_t>(until - from));
            ASSERT_EQ(ranges.Contains(from, until), !part.contains('.')) << bytes;
            std::string gaps(part.size(), 'x');
            for (const auto& [gapBegin, gapEnd] : ranges.GetGaps(from, until)) {
                std::fill(gaps.begin() + (gapBegin - from), gaps.begin() + (gapEnd - from), '.');
            }
            ASSERT_EQ(gaps, part);
            ASSERT_EQ(ranges.Empty(), !bytes.contains('x'));
            ASSERT_EQ(ranges.GetEnd(), static_cast<off_t>(bytes.find_last_of('x') + 1));
        }
    }
}

// A new file, written from the start: all of it is there at any time.
TEST_F(WrittenRangesTest, NewFileIsReadWithoutTheServer)
{
    Start("");
    for (int i = 0; i < 5; ++i) {
        Write(static_cast<off_t>(expected.size()), std::string(70000, static_cast<char>('a' + i)));
        ASSERT_TRUE(Has(0, expected.size())) << i;
    }
    EXPECT_EQ(leaf->GetPiecesStatus()->GetStatus(0), PieceStatus::OnDisk);
    Drain();
    EXPECT_TRUE(Has(0, expected.size())) << "the answers drop nothing";
    EXPECT_EQ(server, expected);
}

TEST_F(WrittenRangesTest, AppendKeepsTheCachedEnd)
{
    Start(std::string(1000, 's'));
    ASSERT_TRUE(Fetch(0));
    Drain();
    Write(1000, "appended");
    EXPECT_TRUE(Has(0, 1008));
    // The same once the block is on disk.
    Drain();
    Write(1008, "more");
    EXPECT_TRUE(Has(0, 1012));
}

// Only the bytes the client did not write come from the server, which may
// have read the block before it got the write.
TEST_F(WrittenRangesTest, FetchedBlockFillsTheGaps)
{
    Start(std::string(static_cast<std::size_t>(2 * Block), 's'));
    Write(100, "before the fetch");
    EXPECT_FALSE(Has(0, 200));
    ASSERT_TRUE(Fetch(0));
    Serve();
    Serve();
    Write(5000, "after the server read it");
    std::string read;
    leaf->AddPendingJob(0, std::make_unique<WaitingRead>(read));
    Drain();
    EXPECT_EQ(read, "again");
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
    EXPECT_EQ(leaf->GetPiecesStatus()->GetStatus(0), PieceStatus::OnDisk);
}

// Reads that waited before the first own write may take the old block, the
// later ones must see the write, though the cache was dropped since.
TEST_F(WrittenRangesTest, ReadAfterAWriteDoesNotGetTheOldBlock)
{
    Start(std::string(1000, 's'));
    ASSERT_TRUE(Fetch(0));
    Serve();
    std::string before;
    std::string after;
    leaf->AddPendingJob(0, std::make_unique<WaitingRead>(before));
    Write(10, "own");
    leaf->AddPendingJob(0, std::make_unique<WaitingRead>(after));
    (void)tree.InvalidateData(inode);
    Drain();
    EXPECT_EQ(before, "now");
    EXPECT_EQ(after, "again");
    EXPECT_FALSE(leaf->IsOnDisk(0, 100));
}

// The read may not end at the old end of the file.
TEST_F(WrittenRangesTest, WritePastTheEndWhileTheBlockIsFetched)
{
    Start(std::string(100, 's'));
    ASSERT_TRUE(Fetch(0));
    Serve();
    Write(300, "far");
    std::string read;
    leaf->AddPendingJob(0, std::make_unique<WaitingRead>(read));
    Drain();
    EXPECT_EQ(read, "again");
    ASSERT_TRUE(Fetch(0)) << "the zeros between come with the next fetch";
    Drain();
    EXPECT_TRUE(Has(0, 303));
}

// Someone else cut the file: the read ends where the data does.
TEST_F(WrittenRangesTest, ShrunkFileEndsTheRead)
{
    Start(std::string(1000, 's'));
    Write(50, "written");
    Drain();
    server.resize(200);
    ASSERT_TRUE(Fetch(0));
    std::string read;
    leaf->AddPendingJob(0, std::make_unique<WaitingRead>(read));
    Drain();
    EXPECT_EQ(read, "end 200");
}

// The block was on its way to the disk when it was written: the older bytes
// must not land on the newer ones.
TEST_F(WrittenRangesTest, EvictedBlockDoesNotOverwriteAWrite)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    ASSERT_TRUE(Fetch(0));
    Drain();
    MoveOneBlockToDisk();
    Write(10, "newer");
    scheduler.RunAll(tree);
    EXPECT_TRUE(Has(10, 5));
    EXPECT_FALSE(leaf->IsOnDisk(0, 100));
}

// Asked for again before it got to the disk: the answer is older than the
// write that follows.
TEST_F(WrittenRangesTest, EvictedBlockThatIsFetchedAgain)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    ASSERT_TRUE(Fetch(0));
    Drain();
    MoveOneBlockToDisk();
    ASSERT_TRUE(Fetch(0));
    Serve();
    scheduler.RunAll(tree);
    Write(10, "newer");
    (void)tree.FreeDiskBlock(FileTree::ShardForInode(inode));
    Write(500, "other");
    Answer();
    const auto has = Has(0, 100);
    EXPECT_TRUE(has || std::string(has.message()) == "not cached") << has.message();
}

// Two copies of the block wait for the disk: the second one counts.
TEST_F(WrittenRangesTest, BlockEvictedTwice)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    for (const auto* text : { "older", "newer" }) {
        server.replace(10, 5, text); // by another client
        expected = server;
        ASSERT_TRUE(Fetch(0));
        Serve();
        Answer();
        MoveOneBlockToDisk();
    }
    scheduler.RunAll(tree);
    EXPECT_EQ(leaf->GetPiecesStatus()->GetStatus(0), PieceStatus::OnDisk);
    EXPECT_TRUE(Has(0, 100));
}

TEST_F(WrittenRangesTest, TruncateKeepsWhatIsBeforeTheEnd)
{
    Start("");
    Write(0, std::string(100000, 'a'));
    Drain();
    Truncate(500);
    EXPECT_TRUE(Has(0, 500));
    // Not the old bytes past the end.
    Write(600, "x");
    EXPECT_FALSE(leaf->IsOnDisk(500, 100));
    EXPECT_TRUE(Has(0, 500));
}

TEST_F(WrittenRangesTest, TooManyPiecesAreForgotten)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    for (off_t offset = 0; offset < 1000; offset += 10) {
        Write(offset, "w");
    }
    EXPECT_FALSE(leaf->IsOnDisk(0, 1));
    ASSERT_TRUE(Fetch(0));
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
}

TEST_F(WrittenRangesTest, FreedAndRefusedBytesAreNotRead)
{
    Start("");
    Write(0, "written");
    Drain();
    EXPECT_TRUE(tree.FreeDiskBlock(FileTree::ShardForInode(inode)));
    EXPECT_FALSE(leaf->IsOnDisk(0, 7));
    Write(0, "written");
    (void)tree.FinishWrite(inode, 0, 7, true, 7);
    EXPECT_FALSE(leaf->IsOnDisk(0, 7));
}

// Whatever happens in whatever order, bytes the cache says it has are those
// the client has to see.
TEST_F(WrittenRangesTest, CachedBytesAreAlwaysRight)
{
    std::mt19937 random(11 + testing::UnitTest::GetInstance()->random_seed()); // 0 without --gtest_shuffle // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed)
    const auto upTo = [&](std::size_t limit) { return static_cast<std::size_t>(random()) % limit; };
    Start(std::string(200000, 's'));
    constexpr std::size_t MaxSize = 4UL * static_cast<std::size_t>(Block);
    std::size_t cached = 0;
    for (int step = 0; step < 6000; ++step) {
        switch (upTo(16)) {
        case 0:
        case 1:
        case 2:
            Write(static_cast<off_t>(upTo(std::min(MaxSize, expected.size() + 3000))), std::string(1 + upTo(upTo(3) == 0 ? 60000 : 2000), static_cast<char>('A' + upTo(26))));
            break;
        case 3:
            Write(static_cast<off_t>(expected.size() % MaxSize), std::string(1 + upTo(20000), static_cast<char>('a' + upTo(26))));
            break;
        case 4:
        case 5:
        case 6:
            Fetch(upTo((expected.size() / static_cast<std::size_t>(Block)) + 1));
            break;
        case 7:
        case 8:
        case 9:
            Serve();
            break;
        case 10:
        case 11:
        case 12:
            Answer();
            break;
        case 13:
            MoveOneBlockToDisk();
            break;
        case 14:
            scheduler.RunAll(tree);
            break;
        default:
            if (const auto kind = upTo(8); kind == 0) {
                Truncate(upTo(MaxSize));
            } else if (kind == 1) {
                (void)tree.InvalidateData(inode);
            } else if (kind == 2) {
                (void)tree.FreeDiskBlock(FileTree::ShardForInode(inode));
            } else {
                // Nothing on its way: blocks in memory, and maybe one leaving it.
                Drain();
                Fetch(upTo((expected.size() / static_cast<std::size_t>(Block)) + 1));
                Drain();
                if (kind < 6) {
                    MoveOneBlockToDisk();
                }
            }
            break;
        }
        ASSERT_EQ(leaf->GetSize(), expected.size()) << step;
        for (int check = 0; check < 4 && !expected.empty(); ++check) {
            const std::size_t offset = upTo(expected.size());
            const std::size_t size = std::min(expected.size() - offset, 1 + upTo(3000));
            const auto status = leaf->GetPiecesStatus()->GetStatus(offset / static_cast<std::size_t>(Block));
            if (status == PieceStatus::Zero) {
                ASSERT_EQ(expected[offset], '\0') << "step " << step;
                continue;
            }
            const auto has = Has(static_cast<off_t>(offset), size);
            ASSERT_TRUE(has || std::string(has.message()) == "not cached") << "step " << step << ": " << has.message() << " at " << offset << " size " << size;
            cached += has ? 1 : 0;
        }
    }
    EXPECT_GT(cached, 5000U) << "the test checks something";
    Drain();
    EXPECT_EQ(server, expected);
}

#endif // __linux__
