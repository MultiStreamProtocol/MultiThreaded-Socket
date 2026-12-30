#include "ByteRanges.hpp"
#include "DiskJob.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <csignal>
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
#include <sys/resource.h>
#include <sys/types.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileCache/ApplyBlockCacheJob.hpp"
#include "FileCache/ApplyWriteToCacheJob.hpp"
#include "FileCache/CacheFile.hpp"
#include "FileCache/EofBlockCacheJob.hpp"
#include "FileCache/ReadReplyJob.hpp"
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
using FastTransport::FileSystem::CacheIndex;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::CacheTreeJob;
using FastTransport::TaskQueue::DiskJob;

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
    void ScheduleDiskJob(std::unique_ptr<DiskJob>&& job) override { _diskJobs.push_back(std::move(job)); }
    void ScheduleCacheTreeJob(std::unique_ptr<CacheTreeJob>&& job) override { _jobs.push_back(std::move(job)); }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }
    void ScheduleReadReply(std::unique_ptr<FastTransport::FileCache::ReadReplyJob>&& job) override { job->Reply(); }

    // The jobs of the cache thread, not those of the disk threads.
    void RunCacheJobs(FileTree& tree)
    {
        while (!_jobs.empty()) {
            const auto job = std::move(_jobs.front());
            _jobs.pop_front();
            job->ExecuteCachedTree(*this, {}, tree);
        }
    }
    void RunDiskJob()
    {
        if (!_diskJobs.empty()) {
            const auto job = std::move(_diskJobs.front());
            _diskJobs.pop_front();
            (void)job->ExecuteDisk(*this, {});
        }
    }
    void RunAll(FileTree& tree)
    {
        while (!_jobs.empty() || !_diskJobs.empty()) {
            RunCacheJobs(tree);
            RunDiskJob();
        }
    }

private:
    std::deque<std::unique_ptr<CacheTreeJob>> _jobs;
    std::deque<std::unique_ptr<DiskJob>> _diskJobs;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

constexpr std::size_t Payload = 1300;

IPacket::List ToPackets(const std::string& bytes)
{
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
        lastWrite = static_cast<std::size_t>(offset);
        expected.resize(std::max(expected.size(), end));
        expected.replace(static_cast<std::size_t>(offset), data.size(), data);
        const auto bytes = std::as_bytes(std::span(data));
        FastTransport::TaskQueue::ApplyWriteToCacheJob(leaf, inode, offset, FastTransport::Test::MakeSharedData(bytes), [&](Change::File file, off_t /*offset*/) {
            unsent.push_back({ .offset = offset, .size = data.size(), .file = std::move(file), .data = data });
        }).ExecuteCachedTree(scheduler, {}, tree);
        if (unsent.back().file != nullptr) {
            ++placed;
            unsent.back().data.clear();
        }
        requests.emplace_back([this, offset, data, end] {
            unsent.pop_front();
            server.resize(std::max(server.size(), end));
            server.replace(static_cast<std::size_t>(offset), data.size(), data);
            answers.emplace_back([this, offset, data] { (void)tree.GetCache().FinishWrite(*leaf, offset, data.size(), false, leaf->GetSize()); });
        });
    }
    void Truncate(std::size_t size)
    {
        expected.resize(size);
        (void)tree.GetCache().TruncateData(*leaf, size);
        unsent.push_back({ .offset = 0, .size = size, .file = nullptr, .data = {} });
        requests.emplace_back([this, size] {
            unsent.pop_front();
            server.resize(size);
        });
    }
    bool Fetch(std::size_t block)
    {
        if (!leaf->Blocks().SetInFlight(block)) {
            return false;
        }
        Request(block, leaf->Blocks().GetMissing(block));
        return true;
    }
    // For a small read out of order.
    bool FetchFor(off_t offset, std::size_t size)
    {
        const auto block = static_cast<std::size_t>(offset / Block);
        if (!leaf->Blocks().SetInFlight(block)) {
            return false;
        }
        Request(block, leaf->Blocks().GetNeeded(block, offset, size));
        return true;
    }
    void Request(std::size_t block, std::pair<off_t, off_t> range)
    {
        const auto [begin, end] = range;
        requests.emplace_back([this, block, begin, end] {
            const off_t offset = static_cast<off_t>(block) * Block;
            const auto from = static_cast<std::size_t>(begin);
            // The answer may be whole packets, so more than was asked for.
            const std::size_t size = (static_cast<std::size_t>(end - begin) + Payload - 1) / Payload * Payload;
            const std::string data = from < server.size() ? server.substr(from, size) : std::string();
            answers.emplace_back([this, offset, begin, end, data] {
                if (data.empty()) {
                    FastTransport::TaskQueue::EofBlockCacheJob(nullptr, inode, offset, begin - offset).ExecuteCachedTree(scheduler, {}, tree);
                } else {
                    FastTransport::TaskQueue::ApplyBlockCacheJob(nullptr, inode, static_cast<std::size_t>(end - offset), offset, begin - offset, ToPackets(data)).ExecuteCachedTree(scheduler, {}, tree);
                }
            });
        });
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
        auto [evicted, offset, size, data, owner, eviction] = tree.GetCache().GetFreeData(CacheIndex::ShardForInode(inode));
        if (!data.empty()) {
            scheduler.Schedule(std::make_unique<FastTransport::FileCache::WriteFileCacheJob>(evicted, size, offset, std::move(data), std::move(owner), eviction));
        }
    }

    // The thread of the cache and the one of the disk go on in any order.
    void RunSomeJobs(std::size_t which)
    {
        if (which == 0) {
            scheduler.RunAll(tree);
        } else if (which == 1) {
            scheduler.RunDiskJob();
        } else {
            scheduler.RunCacheJobs(tree);
        }
    }
    void DropBlockOnItsWayToDisk(bool storeBegun)
    {
        Start(std::string(static_cast<std::size_t>(Block), 's'));
        ASSERT_TRUE(Fetch(0));
        Drain();
        MoveOneBlockToDisk();
        if (storeBegun) {
            scheduler.RunCacheJobs(tree);
        }
        std::string read;
        leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
        (void)tree.GetCache().InvalidateData(*leaf);
        scheduler.RunAll(tree);
        EXPECT_EQ(read, "again");
        EXPECT_TRUE(Fetch(0));
        Drain();
        EXPECT_TRUE(Has(0, 100));
    }

    [[nodiscard]] std::string ReadDisk(off_t offset, std::size_t size) const { return ReadFile(folder / leaf->Blocks().GetCachePath(), offset, size); }
    [[nodiscard]] static std::string ReadFile(const std::filesystem::path& path, off_t offset, std::size_t size)
    {
        std::string bytes(size, '\0');
        const int file = open(path.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
        const ssize_t count = pread(file, bytes.data(), size, offset);
        close(file);
        bytes.resize(static_cast<std::size_t>(std::max<ssize_t>(count, 0)));
        return bytes;
    }
    // What the server gets if the client crashes now, and the next one sends the
    // changes with the data from the cache files (ChangeJournal).
    [[nodiscard]] std::string SendFromCacheFiles() const
    {
        std::string result = server;
        for (const auto& change : unsent) {
            if (change.file == nullptr && change.data.empty()) {
                result.resize(change.size);
                continue;
            }
            std::string data = change.data;
            if (change.file != nullptr) {
                data = ReadFile(change.file->GetPath(), change.offset, change.size);
            }
            const auto offset = static_cast<std::size_t>(change.offset);
            result.resize(std::max(result.size(), offset + change.size));
            result.replace(offset, change.size, data);
        }
        return result;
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
        if (!leaf->Blocks().IsOnDisk(offset, size)) {
            return testing::AssertionFailure() << "not cached";
        }
        return ReadDisk(offset, size) == right ? testing::AssertionSuccess() : testing::AssertionFailure() << "wrong bytes on disk";
    }

    // What a read may do before it looks for its data; 0: also for a Zero block.
    void MaybeStoreZeros(std::size_t offset, std::size_t size, std::size_t which)
    {
        if (which > 3) {
            return;
        }
        if (which == 0) {
            leaf->Blocks().ForgetZeros(offset / static_cast<std::size_t>(Block));
        }
        leaf->Blocks().StoreZeros(static_cast<off_t>(offset), std::min(expected.size() - offset, size));
    }

    // The cache does not have these bytes, or they are right; counts the latter.
    [[nodiscard]] testing::AssertionResult IsRight(std::size_t offset, std::size_t size, std::size_t& cached) const
    {
        size = std::min(expected.size() - offset, size);
        if (leaf->Blocks().GetStatus(offset / static_cast<std::size_t>(Block)) == PieceStatus::Zero) {
            return expected[offset] == '\0' ? testing::AssertionSuccess() : testing::AssertionFailure() << "zeros at " << offset;
        }
        const auto has = Has(static_cast<off_t>(offset), size);
        cached += has ? 1 : 0;
        if (has || std::string(has.message()) == "not cached") {
            return testing::AssertionSuccess();
        }
        return testing::AssertionFailure() << has.message() << " at " << offset << " size " << size;
    }

    std::filesystem::path folder = MakeFolder(); // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    FileTree tree { "/", std::filesystem::path(folder) }; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    CacheScheduler scheduler; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::shared_ptr<Leaf> leaf; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::uint64_t inode = 0; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::size_t lastWrite = 0; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::string server; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::string expected; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::deque<std::function<void()>> requests; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    // The server has not done them: a write, or a truncate without data.
    struct Change {
        using File = std::shared_ptr<const FastTransport::FileSystem::FileCache::CacheFile>;
        off_t offset;
        std::size_t size;
        File file;
        std::string data;
    } __attribute__((aligned(64)));
    std::deque<Change> unsent; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    int placed = 0; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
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
    EXPECT_EQ(leaf->Blocks().GetStatus(0), PieceStatus::OnDisk);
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
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
    Drain();
    EXPECT_EQ(read, "again");
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
    EXPECT_EQ(leaf->Blocks().GetStatus(0), PieceStatus::OnDisk);
}

// Regression guard (generic/263, generic/760): the server read a few bytes past
// the end of the block it was asked for, before a write to them.
TEST_F(WrittenRangesTest, FetchedBlockLeavesTheNextOneAlone)
{
    Start(std::string(static_cast<std::size_t>(2 * Block), 's'));
    Write(0, std::string(100, 'a'));
    Serve();
    ASSERT_TRUE(Fetch(0));
    Serve();
    Write(Block, std::string(5000, 'b'));
    ASSERT_TRUE(Has(Block, 5000));
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
    EXPECT_TRUE(Has(Block, 5000));
}

// The bytes the server sent past the block are kept, up to the client's own.
TEST_F(WrittenRangesTest, EndOfAnAnswerIsKeptForTheNextBlock)
{
    Start(std::string(static_cast<std::size_t>(2 * Block), 's'));
    Write(0, std::string(100, 'a'));
    ASSERT_TRUE(Fetch(0));
    Write(Block + 50, "own");
    Drain();
    // It sent whole packets from byte 100 on.
    constexpr auto Asked = static_cast<std::size_t>(Block) - 100;
    constexpr std::size_t Tail = ((Asked + Payload - 1) / Payload * Payload) - Asked;
    static_assert(Tail > 53);
    EXPECT_TRUE(Has(Block, Tail));
    EXPECT_FALSE(Has(Block, Tail + 1));
    ASSERT_TRUE(Fetch(1));
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(2 * Block)));
}

// The answer is older than the truncate.
TEST_F(WrittenRangesTest, EndOfAnAnswerIsNotKeptAfterATruncate)
{
    Start(std::string(static_cast<std::size_t>(2 * Block), 's'));
    Write(0, std::string(100, 'a'));
    Serve();
    ASSERT_TRUE(Fetch(0));
    Serve();
    Truncate(static_cast<std::size_t>(Block) + 50);
    Truncate(static_cast<std::size_t>(2 * Block));
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(Block, 100));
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
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(before));
    Write(10, "own");
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(after));
    (void)tree.GetCache().InvalidateData(*leaf);
    Drain();
    EXPECT_EQ(before, "now");
    EXPECT_EQ(after, "again");
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(0, 100));
}

// The read may not end at the old end of the file.
TEST_F(WrittenRangesTest, WritePastTheEndWhileTheBlockIsFetched)
{
    Start(std::string(100, 's'));
    ASSERT_TRUE(Fetch(0));
    Serve();
    Write(300, "far");
    std::string read;
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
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
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
    Drain();
    EXPECT_EQ(read, "end 200");
}

// No space for the answer in the cache file: the block is fetched again, into
// memory.
TEST_F(WrittenRangesTest, ReadGoesOnWhenTheAnswerCannotBeStored)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    Write(100, "written");
    Drain();
    ASSERT_TRUE(Fetch(0));
    std::string read;
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
    Serve();

    rlimit old {};
    ASSERT_EQ(getrlimit(RLIMIT_FSIZE, &old), 0);
    auto* const oldHandler = std::signal(SIGXFSZ, SIG_IGN); // NOLINT(performance-no-int-to-ptr,cppcoreguidelines-pro-type-cstyle-cast)
    rlimit low = old;
    low.rlim_cur = 50;
    ASSERT_EQ(setrlimit(RLIMIT_FSIZE, &low), 0);
    Answer();
    ASSERT_EQ(setrlimit(RLIMIT_FSIZE, &old), 0);
    (void)std::signal(SIGXFSZ, oldHandler);

    EXPECT_EQ(read, "again");
    ASSERT_TRUE(Fetch(0)) << "nothing else would wake the reads";
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
}

// As above, but nothing is left of the part that was asked for: a read that
// asked again would do so until the client learns the new size.
TEST_F(WrittenRangesTest, FileThatShrankToTheWrittenPartEndsTheRead)
{
    Start(std::string(1000, 's'));
    Write(0, std::string(200, 'w'));
    server.resize(200);
    ASSERT_TRUE(Fetch(0));
    std::string during;
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(during));
    // The fetch is answered first: the server may not have the write yet.
    std::swap(requests.front(), requests.back());
    Serve();
    Answer();
    EXPECT_EQ(during, "again");

    Drain();
    server.resize(200);
    ASSERT_TRUE(Fetch(0));
    std::string read;
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
    Drain();
    EXPECT_EQ(read, "end 200");
}

// A small read out of order takes 32 KB from there on, the next one in the block the rest.
TEST_F(WrittenRangesTest, SmallReadTakesAPartOfABlock)
{
    Start(std::string(static_cast<std::size_t>(3 * Block), 's'));
    ASSERT_TRUE(FetchFor(50000, 4096));
    Drain();
    EXPECT_TRUE(Has(50000, 4096));
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(49999, 1));
    constexpr off_t Ahead = 26 * Payload;
    EXPECT_TRUE(Has(50000, Ahead)) << "32 KB, in whole packets";
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(50000 + Ahead, 1));
    ASSERT_TRUE(FetchFor(90000, 4096));
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));

    // Over the end of a block: with one request.
    ASSERT_TRUE(FetchFor((2 * Block) - 1000, 4096));
    Drain();
    EXPECT_TRUE(Has((2 * Block) - 1000, 32768));
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(Block + Payload, 1)) << "not all of the block, though the answer before had its first bytes";
}

TEST_F(WrittenRangesTest, LargeReadOrSmallFileTakesTheWholeBlock)
{
    Start(std::string(static_cast<std::size_t>(Block) + 20000, 's'));
    constexpr std::pair<off_t, off_t> First { 0, Block };
    constexpr std::pair<off_t, off_t> Second { Block, 2 * Block };
    EXPECT_EQ(leaf->Blocks().GetNeeded(0, 5000, 128UL * 1024), First);
    EXPECT_EQ(leaf->Blocks().GetNeeded(1, Block + 5000, 4096), Second) << "little more than the read";
}

// Someone else cut the file, and the client has old bytes after its new end. A
// read that asked for the missing part again would do so until the client learns
// the new size.
TEST_F(WrittenRangesTest, OldPartAfterTheEndDoesNotKeepAReadWaiting)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    ASSERT_TRUE(FetchFor(50000, 4096));
    Drain();
    server.resize(200);
    std::string read;
    for (int fetches = 0; fetches < 3 && !read.starts_with("end"); ++fetches) {
        ASSERT_TRUE(Fetch(0));
        leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
        Drain();
    }
    EXPECT_EQ(read, "end 200");

    // Nothing at all is left where the read is.
    (void)tree.GetCache().InvalidateData(*leaf);
    ASSERT_TRUE(FetchFor(70000, 4096));
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
    Drain();
    EXPECT_EQ(read, "end 70000");
}

// The file changed while a part was on its way.
TEST_F(WrittenRangesTest, PartFromBeforeAChangeIsNotUsed)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    ASSERT_TRUE(FetchFor(50000, 4096));
    Serve();
    std::string read;
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
    server.replace(50000, 5, "other");
    expected = server;
    (void)tree.GetCache().ReplaceRange(*leaf, 50000, 5, expected.size());
    Answer();
    EXPECT_EQ(read, "again");
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(50000, 5));
    ASSERT_TRUE(FetchFor(50000, 4096));
    Drain();
    EXPECT_TRUE(Has(50000, 4096));
}

// The rest of the block was dropped while the missing part was on its way.
TEST_F(WrittenRangesTest, PartOfADroppedBlockIsNotUsed)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    // The missing part at the end of the block, then at its start.
    for (const off_t written : { off_t { 0 }, off_t { 50000 } }) {
        (void)tree.GetCache().InvalidateData(*leaf);
        Write(written, std::string(static_cast<std::size_t>(Block) - 50000, 'w'));
        Drain();
        ASSERT_TRUE(Fetch(0));
        std::string read;
        leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(read));
        (void)tree.GetCache().InvalidateData(*leaf);
        Drain();
        EXPECT_EQ(read, "again");
        EXPECT_FALSE(Has(0, 100));
        ASSERT_TRUE(Fetch(0));
        Drain();
        EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
    }
}

// Read ahead: no request for a block that is there up to the end of the file.
TEST_F(WrittenRangesTest, NothingIsMissingOfAWrittenEnd)
{
    Start("");
    Write(0, "all of the file");
    const auto [begin, end] = leaf->Blocks().GetMissing(0);
    EXPECT_EQ(begin, end);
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
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(0, 100));
}

// Asked for again before it got to the disk: the answer is older than the
// write that follows.
TEST_F(WrittenRangesTest, EvictedBlockThatIsFetchedAgain)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    ASSERT_TRUE(Fetch(0));
    Drain();
    MoveOneBlockToDisk();
    (void)tree.GetCache().InvalidateData(*leaf);
    ASSERT_TRUE(Fetch(0));
    Serve();
    scheduler.RunAll(tree);
    Write(10, "newer");
    (void)tree.GetCache().FreeDiskBlock(CacheIndex::ShardForInode(inode));
    Write(500, "other");
    Answer();
    const auto has = Has(0, 100);
    EXPECT_TRUE(has || std::string(has.message()) == "not cached") << has.message();
}

// A disk thread writes the block while the client writes to it: the older bytes
// land last, and must not count.
TEST_F(WrittenRangesTest, WriteWhileTheBlockIsStored)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    ASSERT_TRUE(Fetch(0));
    Drain();
    MoveOneBlockToDisk();
    scheduler.RunCacheJobs(tree);
    Write(10, "newer");
    scheduler.RunAll(tree);
    const auto has = Has(10, 5);
    EXPECT_TRUE(has || std::string(has.message()) == "not cached") << has.message();
    // Nothing is in the way of the next write.
    Write(10, "again");
    EXPECT_TRUE(Has(10, 5));
}

// The block is neither in memory nor on disk yet, but the client has it: the
// server is not asked.
TEST_F(WrittenRangesTest, ReadWaitsForTheBlockToBeStored)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    ASSERT_TRUE(Fetch(0));
    Drain();
    MoveOneBlockToDisk();
    EXPECT_FALSE(Fetch(0));
    std::string before;
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(before));
    scheduler.RunCacheJobs(tree);
    EXPECT_FALSE(Fetch(0));
    std::string during;
    leaf->Blocks().AddPendingJob(0, std::make_unique<WaitingRead>(during));
    EXPECT_EQ(before, "");
    scheduler.RunAll(tree);
    EXPECT_EQ(before, "again");
    EXPECT_EQ(during, "again");
    EXPECT_TRUE(Has(0, 100));
}

// The block was dropped on its way to the disk: the read that waited for that
// has to ask the server, nothing else wakes it.
TEST_F(WrittenRangesTest, ReadGoesOnWhenTheBlockIsDroppedBeforeItIsStored)
{
    DropBlockOnItsWayToDisk(false);
}

TEST_F(WrittenRangesTest, ReadGoesOnWhenTheBlockIsDroppedWhileItIsStored)
{
    DropBlockOnItsWayToDisk(true);
}

// Two copies of the block wait for the disk: the second one counts.
TEST_F(WrittenRangesTest, BlockEvictedTwice)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    for (const auto* text : { "older", "newer" }) {
        server.replace(10, 5, text); // by another client
        expected = server;
        (void)tree.GetCache().InvalidateData(*leaf);
        ASSERT_TRUE(Fetch(0));
        Serve();
        Answer();
        MoveOneBlockToDisk();
    }
    scheduler.RunAll(tree);
    EXPECT_EQ(leaf->Blocks().GetStatus(0), PieceStatus::OnDisk);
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
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(500, 100));
    EXPECT_TRUE(Has(0, 500));
}

// What is missing before the zeros is asked for, and the answer does not go over them.
TEST_F(WrittenRangesTest, FetchedBlockLeavesTheZerosAlone)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    Truncate(500);
    Truncate(static_cast<std::size_t>(Block));
    Write(600, "own");
    EXPECT_EQ(leaf->Blocks().GetMissing(0), (std::pair<off_t, off_t> { 0, 500 }));
    ASSERT_TRUE(Fetch(0));
    // Read by the server before the truncates.
    std::swap(requests.front(), requests.back());
    Serve();
    Answer();
    leaf->Blocks().StoreZeros(0, static_cast<std::size_t>(Block));
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
}

TEST_F(WrittenRangesTest, TooManyPiecesAreForgotten)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    for (off_t offset = 0; offset < 1000; offset += 10) {
        Write(offset, "w");
    }
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(0, 1));
    ASSERT_TRUE(Fetch(0));
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
}

TEST_F(WrittenRangesTest, FreedAndRefusedBytesAreNotRead)
{
    Start("");
    Write(0, "written");
    Drain();
    EXPECT_TRUE(tree.GetCache().FreeDiskBlock(CacheIndex::ShardForInode(inode)));
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(0, 7));
    Write(0, "written");
    (void)tree.GetCache().FinishWrite(*leaf, 0, 7, true, 7);
    EXPECT_FALSE(leaf->Blocks().IsOnDisk(0, 7));
}

// The only copy of a write the server has not confirmed is in the cache file.
TEST_F(WrittenRangesTest, UnconfirmedWriteIsNotFreed)
{
    Start("");
    Write(0, "first");
    Write(Block, "second");
    Serve();
    Answer();
    ASSERT_TRUE(tree.GetCache().FreeDiskBlock(CacheIndex::ShardForInode(inode)));
    EXPECT_FALSE(tree.GetCache().FreeDiskBlock(CacheIndex::ShardForInode(inode)));
    EXPECT_EQ(SendFromCacheFiles(), expected);
    Drain();
    EXPECT_TRUE(tree.GetCache().FreeDiskBlock(CacheIndex::ShardForInode(inode)));
}

TEST_F(WrittenRangesTest, UnconfirmedWriteOutlivesTheCachedData)
{
    Start(std::string(1000, 's'));
    Write(10, "own");
    const auto path = folder / leaf->Blocks().GetCachePath();
    (void)tree.GetCache().InvalidateData(*leaf);
    EXPECT_EQ(tree.GetCache().GetDiskUsage(), 0U);
    EXPECT_NE(folder / leaf->Blocks().GetCachePath(), path) << "what is cached now does not go there";
    Write(500, "more");
    EXPECT_EQ(SendFromCacheFiles(), expected);
    Drain();
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_TRUE(Has(500, 4));
}

// The cache forgot where the write is, so what the server sent, maybe without it,
// must not go over it.
TEST_F(WrittenRangesTest, FetchedBlockDoesNotOverwriteAnUnconfirmedWrite)
{
    Start(std::string(static_cast<std::size_t>(Block), 's'));
    Write(10, "own");
    (void)tree.GetCache().DropBlock(*leaf, 0);
    const std::string old = server;
    // An answer from before the write, for a part of the block.
    Write(5000, "later");
    auto fetched = ToPackets(old);
    (void)leaf->Blocks().MergeBlock(0, 0, old.size(), static_cast<off_t>(old.size()), fetched);
    EXPECT_EQ(SendFromCacheFiles(), expected);
    // The same for the whole block, which goes to the disk from the memory.
    fetched = ToPackets(old);
    (void)tree.GetCache().AddData(*leaf, 0, old.size(), std::move(fetched));
    MoveOneBlockToDisk();
    scheduler.RunAll(tree);
    EXPECT_EQ(SendFromCacheFiles(), expected);
    (void)tree.GetCache().AddData(*leaf, 0, old.size(), ToPackets(old));
    Write(6000, "last");
    EXPECT_EQ(SendFromCacheFiles(), expected);
    Drain();
    ASSERT_TRUE(Fetch(0));
    Drain();
    EXPECT_TRUE(Has(0, static_cast<std::size_t>(Block)));
}

// The same for what an answer for the block before brings of this one.
TEST_F(WrittenRangesTest, EndOfAnAnswerDoesNotOverwriteAnUnconfirmedWrite)
{
    Start(std::string(static_cast<std::size_t>(2 * Block), 's'));
    Write(Block + 10, "own");
    (void)tree.GetCache().DropBlock(*leaf, 1);
    auto fetched = ToPackets(server.substr(0, static_cast<std::size_t>(Block) + 100));
    leaf->Blocks().KeepTail(0, 0, static_cast<std::size_t>(Block) + 100, fetched);
    EXPECT_EQ(SendFromCacheFiles(), expected);
    Drain();
}

// Whatever happens in whatever order, bytes the cache says it has are those
// the client has to see, and those the server has not got are in the cache files.
TEST_F(WrittenRangesTest, CachedBytesAreAlwaysRight)
{
    std::mt19937 random(11 + testing::UnitTest::GetInstance()->random_seed()); // 0 without --gtest_shuffle // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed)
    const auto upTo = [&](std::size_t limit) { return static_cast<std::size_t>(random()) % limit; };
    Start(std::string(200000, 's'));
    constexpr std::size_t MaxSize = 4UL * static_cast<std::size_t>(Block);
    std::size_t cached = 0;
    for (int step = 0; step < 6000; ++step) {
        switch (upTo(20)) {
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
        case 18:
        case 19:
            FetchFor(static_cast<off_t>(upTo(expected.size() + 1)), 1 + upTo(20000));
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
        case 15:
        case 16:
            RunSomeJobs(upTo(4));
            break;
        default:
            if (const auto kind = upTo(8); kind == 0) {
                Truncate(upTo(MaxSize));
            } else if (kind == 1) {
                (void)tree.GetCache().InvalidateData(*leaf);
            } else if (kind == 2) {
                (void)tree.GetCache().FreeDiskBlock(CacheIndex::ShardForInode(inode));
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
            const std::size_t offset = check == 0 ? std::min(lastWrite, expected.size() - 1) : upTo(expected.size());
            const std::size_t size = 1 + upTo(check == 0 ? 10 : 3000);
            MaybeStoreZeros(offset, size, upTo(16));
            const auto right = IsRight(offset, size, cached);
            ASSERT_TRUE(right) << "step " << step << ": " << right.message();
        }
        ASSERT_TRUE(step % 10 != 0 || SendFromCacheFiles() == expected) << step;
    }
    EXPECT_GT(cached, 5000U) << "the test checks something";
    EXPECT_GT(placed, 1000) << "the journal needs no copy";
    Drain();
    EXPECT_EQ(server, expected);
}

#endif // __linux__
