#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include "CacheIndex.hpp"
#include "CacheTreeJob.hpp"
#include "ClientMessageTypeReadJob.hpp"
#include "ClientTaskScheduler.hpp"
#include "ConnectionContext.hpp"
#include "DiskJob.hpp"
#include "FakeSession.hpp"
#include "FileCache/FuseReadFileJob.hpp"
#include "FileCache/StoreBlockJob.hpp"
#include "FileCache/WriteFileCacheJob.hpp"
#include "FileSystem/ResponseInFuseNetworkJob.hpp"
#include "FileTree.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "IStatistics.hpp"
#include "ITaskScheduler.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "PayloadSize.hpp"
#include "RemoteFileHandle.hpp"
#include "SendPool.hpp"
#include "Statistics.hpp"
#include "TestPacketSize.hpp"
#include "TestTime.hpp"

namespace {

using FastTransport::Protocol::ConnectionContext;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::IStatistics;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::SendPool;
using FastTransport::TaskQueue::ITaskScheduler;
using FastTransport::TaskQueue::ResponseInFuseNetworkJob;
using FastTransport::Test::FakeSession;

// The application has all the receive packets: nothing arrives until it gives some back.
class FullConnection : public FastTransport::Protocol::IConnection {
public:
    FullConnection() { _sendPool->GiveBack(FastTransport::Test::CreateBuffers(100)); }

    [[nodiscard]] bool IsConnected() const override { return true; }
    [[nodiscard]] const IStatistics& GetStatistics() const override { return _statistics; }
    [[nodiscard]] ConnectionContext& GetContext() override { return _context; }
    [[nodiscard]] IPacket::List GetFreeSendPackets(std::stop_token /*stop*/) override { return _sendPool->TakeAll(); }
    [[nodiscard]] IPacket::List TryGetFreeSendPackets() override { return _sendPool->TakeAll(); }
    [[nodiscard]] std::shared_ptr<SendPool> GetSendPool() override { return _sendPool; }
    void Send(IPacket::List&& data) override
    {
        MessageReader message(std::move(data));
        MessageType type {};
        message >> type;
        std::uint64_t firstField = 0;
        message >> firstField;
        {
            const std::scoped_lock lock(_mutex);
            _sent.emplace_back(type, message.GetId());
            _firstFields[message.GetId()] = firstField;
            _changed.notify_all();
        }
        _sendPool->GiveBack(message.GetPackets());
    }
    [[nodiscard]] IPacket::List Send2(std::stop_token /*stop*/, IPacket::List&& data) override
    {
        Send(std::move(data));
        return _sendPool->TakeAll();
    }
    [[nodiscard]] IPacket::List Recv(std::stop_token stop, IPacket::List&& freePackets) override
    {
        AddFreeRecvPackets(std::move(freePackets));
        std::unique_lock lock(_mutex);
        _reading = true;
        _changed.notify_all();
        if (_broken) {
            throw std::runtime_error("receive failed");
        }
        _changed.wait(lock, stop, [this] { return !_delivered.empty(); });
        IPacket::List delivered;
        delivered.swap(_delivered);
        return delivered;
    }
    [[nodiscard]] IPacket::List Recv(std::size_t /*size*/, std::stop_token stop, IPacket::List&& freePackets) override { return Recv(std::move(stop), std::move(freePackets)); }
    void AddFreeRecvPackets(IPacket::List&& freePackets) override
    {
        const std::scoped_lock lock(_mutex);
        _returned.splice(std::move(freePackets));
        _changed.notify_all();
    }
    void AddFreeSendPackets(IPacket::List&& freePackets) override { _sendPool->GiveBack(std::move(freePackets)); }
    [[nodiscard]] std::chrono::steady_clock::duration GetSilence() const override { return {}; }
    void Close() override { }
    [[nodiscard]] bool IsClosed() const override { return false; }

    // The next Recv returns them.
    void Deliver(IPacket::List&& packets)
    {
        const std::scoped_lock lock(_mutex);
        _delivered.splice(std::move(packets));
        _changed.notify_all();
    }
    // The IDs of the messages of this type sent so far, at least `count` unless it takes too long.
    [[nodiscard]] std::vector<std::uint64_t> WaitForSent(MessageType type, std::size_t count)
    {
        std::vector<std::uint64_t> ids;
        std::unique_lock lock(_mutex);
        _changed.wait_for(lock, Patience(), [&] {
            ids.clear();
            for (const auto& [sentType, sentId] : _sent) {
                if (sentType == type) {
                    ids.push_back(sentId);
                }
            }
            return ids.size() >= count;
        });
        return ids;
    }
    // What a message that was sent has after its type.
    [[nodiscard]] std::uint64_t GetFirstField(std::uint64_t messageId)
    {
        const std::scoped_lock lock(_mutex);
        return _firstFields.at(messageId);
    }
    // From now on Recv throws.
    void Break()
    {
        const std::scoped_lock lock(_mutex);
        _broken = true;
    }

    [[nodiscard]] bool WaitForReader()
    {
        std::unique_lock lock(_mutex);
        return _changed.wait_for(lock, Patience(), [this] { return _reading; });
    }
    [[nodiscard]] bool WaitForReturned(std::size_t packets)
    {
        std::unique_lock lock(_mutex);
        return _changed.wait_for(lock, Patience(), [&] { return _returned.size() == packets; });
    }

private:
    static std::chrono::steady_clock::duration Patience() { return FastTransport::Test::TimeLimit(std::chrono::seconds(5)); }

    FastTransport::Protocol::Statistics _statistics;
    ConnectionContext _context;
    std::shared_ptr<SendPool> _sendPool = std::make_shared<SendPool>();
    std::mutex _mutex;
    std::condition_variable_any _changed;
    bool _reading = false;
    bool _broken = false;
    IPacket::List _delivered;
    IPacket::List _returned;
    std::vector<std::pair<MessageType, std::uint64_t>> _sent;
    std::unordered_map<std::uint64_t, std::uint64_t> _firstFields;
};

// Fails before it has taken its request.
class ThrowingAnswerJob : public ResponseInFuseNetworkJob {
public:
    Message ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& /*fileTree*/) override { throw std::runtime_error("answer failed"); }
};

class SignallingAnswerJob : public ResponseInFuseNetworkJob {
public:
    explicit SignallingAnswerJob(std::promise<void>& executed)
        : _executed(executed)
    {
    }

    Message ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& /*fileTree*/) override
    {
        _executed.get().set_value();
        return {};
    }

private:
    std::reference_wrapper<std::promise<void>> _executed;
};

// A message of one packet, as the server answers a getattr that failed.
IPacket::List MakeAnswer(MessageType type, std::uint64_t requestId, int error)
{
    MessageWriter writer(FastTransport::Test::CreateBuffers(2));
    writer.SetId(requestId);
    writer << type << requestId << error;
    return writer.GetWritedPackets();
}

// The answer to a block fetch that failed.
IPacket::List MakeReadError(FullConnection& connection, std::uint64_t requestId, int error)
{
    MessageWriter writer(FastTransport::Test::CreateBuffers(2));
    writer.SetId(requestId);
    writer << MessageType::ResponseRead << connection.GetFirstField(requestId) << FastTransport::FileSystem::RemoteFileId::Invalid << error;
    return writer.GetWritedPackets();
}

// Holds the main queue until it may go on.
class HoldMainQueueJob : public ResponseInFuseNetworkJob {
public:
    explicit HoldMainQueueJob(std::shared_future<void> release)
        : _release(std::move(release))
    {
    }

    Message ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& /*fileTree*/) override
    {
        _release.wait();
        return {};
    }

private:
    std::shared_future<void> _release;
};

bool WaitForReplies(FakeSession& session, int replies)
{
    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(std::chrono::seconds(5));
    while (session.Replies() < replies) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

// Notes the thread it runs on.
class ThreadNoteJob : public FastTransport::TaskQueue::DiskJob {
public:
    ThreadNoteJob(std::uint64_t inode, std::promise<std::thread::id>& thread)
        : _inode(inode)
        , _thread(thread)
    {
    }

    [[nodiscard]] std::optional<std::uint64_t> GetWrittenInode() const override { return _inode; }
    Data ExecuteDisk(ITaskScheduler& /*scheduler*/, Data&& free) override
    {
        _thread.get().set_value(std::this_thread::get_id());
        return std::move(free);
    }

private:
    std::uint64_t _inode;
    std::reference_wrapper<std::promise<std::thread::id>> _thread;
};

class SignallingCacheJob : public FastTransport::TaskQueue::CacheTreeJob {
public:
    SignallingCacheJob(std::uint64_t inode, std::promise<void>& ran)
        : _inode(inode)
        , _ran(ran)
    {
    }
    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return _inode; }
    void ExecuteCachedTree(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FastTransport::FileSystem::FileTree& /*tree*/) override { _ran.get().set_value(); }

private:
    std::uint64_t _inode;
    std::reference_wrapper<std::promise<void>> _ran;
};

// A file of one block, which is in memory.
FastTransport::FileSystem::Leaf& AddCachedFile(FastTransport::FileSystem::FileTree& tree)
{
    constexpr auto Block = static_cast<std::size_t>(FastTransport::FileSystem::Leaf::BlockSize);
    auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, Block);
    auto packets = FastTransport::Test::CreateBuffers(FastTransport::Protocol::CountPackets(Block, FastTransport::Test::PayloadSize()));
    for (auto& packet : packets) {
        packet->SetPayloadSize(FastTransport::Test::PayloadSize());
    }
    (void)tree.GetCache().AddData(leaf, 0, Block, std::move(packets));
    return leaf;
}

std::unique_ptr<FastTransport::FileCache::FuseReadFileJob> ReadAll(FakeSession& session, const FastTransport::FileSystem::Leaf& leaf)
{
    return std::make_unique<FastTransport::FileCache::FuseReadFileJob>(session.NewRequest(), FastTransport::Test::InodeOf(leaf), leaf.GetSize(), 0, FastTransport::FileSystem::RemoteFileId::Invalid);
}

// Returns after a while if the process does not end.
void ReadFromBrokenConnection()
{
    FullConnection connection;
    connection.Break();
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
    scheduler.Schedule(FastTransport::TaskQueue::ClientMessageTypeReadJob::Create(tree, {}));
    // Nothing is returned: this only waits.
    (void)connection.WaitForReturned(1);
}

} // namespace

// Regression guard: the packets went back through the queue whose thread waits
// for the rest of a message. With all of them there, neither got any further
// (RemoteFileSystemTest.ParallelListAndReadFiles stalled).
TEST(TaskSchedulerTest, ReceivedPacketsReturnWhileTheReaderWaits)
{
    FullConnection connection;
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
    scheduler.Schedule(FastTransport::TaskQueue::ClientMessageTypeReadJob::Create(tree, {}));
    ASSERT_TRUE(connection.WaitForReader());

    // A block that left the memory, too short for the cache file.
    scheduler.ScheduleCacheTreeJob(std::make_unique<FastTransport::FileCache::WriteFileCacheJob>(0, 0, 0, FastTransport::Test::CreateBuffers(10), nullptr, 0));

    EXPECT_TRUE(connection.WaitForReturned(10));
}

// Regression guard: all disk threads wrote the blocks of one file to its cache file,
// and spun while the kernel let in one at a time.
TEST(TaskSchedulerTest, OneThreadWritesACacheFile)
{
    EXPECT_EQ(FastTransport::FileCache::StoreBlockJob(nullptr, 7, nullptr, 0, 0, {}, 0).GetWrittenInode(), 7U);

    FullConnection connection;
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
    const auto threadFor = [&](std::uint64_t inode) {
        std::promise<std::thread::id> thread;
        scheduler.ScheduleDiskJob(std::make_unique<ThreadNoteJob>(inode, thread));
        return thread.get_future().get();
    };
    using FastTransport::FileSystem::CacheIndex;
    const auto thread = threadFor(CacheIndex::InodeOfShard(0));
    for (int i = 0; i < 8; ++i) {
        EXPECT_EQ(threadFor(CacheIndex::InodeOfShard(0)), thread);
    }
    EXPECT_NE(threadFor(CacheIndex::InodeOfShard(1)), thread) << "other files need not wait";
}

// The job that read the message threw, and nothing was read from then on.
TEST(TaskSchedulerTest, UnknownMessageDoesNotStopTheReader)
{
    constexpr int UnknownType = 9999;
    FakeSession session;
    FullConnection connection;
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
    scheduler.GetPendingRequests().Add(1, session.NewRequest());
    scheduler.GetPendingRequests().Add(2, session.NewRequest());
    scheduler.Schedule(FastTransport::TaskQueue::ClientMessageTypeReadJob::Create(tree, {}));

    connection.Deliver(MakeAnswer(static_cast<MessageType>(UnknownType), 1, 0)); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    ASSERT_TRUE(WaitForReplies(session, 1));
    EXPECT_EQ(session.LastError(), -EIO);

    connection.Deliver(MakeAnswer(MessageType::ResponseGetAttr, 2, ENOENT));
    ASSERT_TRUE(WaitForReplies(session, 2));
    EXPECT_EQ(session.LastError(), -ENOENT);
    EXPECT_TRUE(connection.WaitForReturned(2));
}

// The application got no reply before the client ended.
TEST(TaskSchedulerTest, AnswerThatThrowsFailsItsRequest)
{
    FakeSession session;
    std::promise<void> executed;
    const auto done = executed.get_future();
    FullConnection connection;
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    {
        FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
        scheduler.GetPendingRequests().Add(1, session.NewRequest());

        auto failing = std::make_unique<ThrowingAnswerJob>();
        failing->InitReader(MessageReader(MakeAnswer(MessageType::ResponseGetAttr, 1, 0)));
        scheduler.Schedule(std::move(failing));
        scheduler.Schedule(std::make_unique<SignallingAnswerJob>(executed));

        ASSERT_EQ(done.wait_for(FastTransport::Test::TimeLimit(std::chrono::seconds(5))), std::future_status::ready);
        EXPECT_EQ(session.Replies(), 1);
        EXPECT_EQ(session.LastError(), -EIO);
        EXPECT_TRUE(connection.WaitForReturned(1));
    }
    EXPECT_EQ(session.Replies(), 1) << "it has its reply";
}

// Each block woke the main queue, which only passed it on to the shard.
TEST(TaskSchedulerTest, BlocksDoNotWaitForTheMainQueue)
{
    FakeSession session;
    FullConnection connection;
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4096);
    std::promise<void> release;
    FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
    scheduler.Schedule(FastTransport::TaskQueue::ClientMessageTypeReadJob::Create(tree, {}));
    scheduler.Schedule(ReadAll(session, leaf));
    const auto requests = connection.WaitForSent(MessageType::RequestRead, 1);
    ASSERT_EQ(requests.size(), 1U);

    scheduler.Schedule(std::make_unique<HoldMainQueueJob>(release.get_future().share()));
    connection.Deliver(MakeReadError(connection, requests.front(), ENXIO));
    EXPECT_TRUE(WaitForReplies(session, 1));
    EXPECT_EQ(session.LastError(), -ENXIO);
    EXPECT_TRUE(connection.WaitForReturned(1));
    release.set_value();
}

// The main queue does not see the answer. If it did not know of it either, it would ask a
// new server for the block again, and the answer would name a file that may be gone.
TEST(TaskSchedulerTest, AnsweredReadIsNotSentToANewServer)
{
    FakeSession session;
    FullConnection connection;
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    const auto& answered = tree.GetRoot().AddChild("answered", std::filesystem::file_type::regular, 4096);
    const auto& waiting = tree.GetRoot().AddChild("waiting", std::filesystem::file_type::regular, 4096);
    FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
    scheduler.Schedule(FastTransport::TaskQueue::ClientMessageTypeReadJob::Create(tree, {}));
    scheduler.Schedule(ReadAll(session, answered));
    ASSERT_EQ(connection.WaitForSent(MessageType::RequestRead, 1).size(), 1U);
    scheduler.Schedule(ReadAll(session, waiting));
    auto requests = connection.WaitForSent(MessageType::RequestRead, 2);
    ASSERT_EQ(requests.size(), 2U);
    connection.Deliver(MakeReadError(connection, requests.front(), ENXIO));
    ASSERT_TRUE(WaitForReplies(session, 1));

    scheduler.OnConnectionRestarted();
    MessageWriter ready(FastTransport::Test::CreateBuffers(2));
    ready << MessageType::NotifySession << std::string("boot") << std::uint64_t { 0 } << std::uint64_t { 0 };
    ready << uid_t { 0 } << gid_t { 0 } << mode_t { 0755 } << std::uint64_t { 2 } << std::uint64_t { 0 };
    connection.Deliver(ready.GetWritedPackets());

    // Which one was sent again, and no other before the next message.
    requests = connection.WaitForSent(MessageType::RequestRead, 3);
    ASSERT_EQ(requests.size(), 3U);
    EXPECT_EQ(requests.at(2), requests.at(1));
    connection.Deliver(MakeReadError(connection, requests.at(1), ENXIO));
    EXPECT_TRUE(WaitForReplies(session, 2));
    EXPECT_EQ(connection.WaitForSent(MessageType::RequestRead, 3).size(), 3U);
}

// The process went on with a mount that hangs.
TEST(TaskSchedulerTest, ReaderThatFailsEndsTheProcess)
{
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(ReadFromBrokenConnection(), testing::KilledBySignal(SIGABRT), "receive failed");
}

// Regression guard: the shard of a file copied the replies to all its reads itself, one
// after another, and was the limit of a fast read.
TEST(TaskSchedulerTest, RepliesToLargeReadsDoNotHoldTheShard)
{
    // Most replies wait until the test reads them.
    constexpr int Reads = 12;
    FakeSession session;
    session.LimitUnreadReplies(2 * static_cast<int>(FastTransport::FileSystem::Leaf::BlockSize));
    FullConnection connection;
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    const auto& leaf = AddCachedFile(tree);
    FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
    for (int i = 0; i < Reads; ++i) {
        scheduler.Schedule(ReadAll(session, leaf));
    }
    std::promise<void> ran;
    scheduler.Schedule(std::make_unique<SignallingCacheJob>(FastTransport::Test::InodeOf(leaf), ran));
    EXPECT_EQ(ran.get_future().wait_for(FastTransport::Test::TimeLimit(std::chrono::seconds(5))), std::future_status::ready);
    EXPECT_TRUE(WaitForReplies(session, Reads));
}

TEST(TaskSchedulerTest, EachReadGetsOneReplyWhenTheClientEnds)
{
    constexpr int Reads = 100;
    FakeSession session;
    session.LimitUnreadReplies(2 * static_cast<int>(FastTransport::FileSystem::Leaf::BlockSize));
    FullConnection connection;
    FastTransport::FileSystem::FileTree tree("/", std::filesystem::temp_directory_path());
    const auto& leaf = AddCachedFile(tree);
    std::vector<std::unique_ptr<FastTransport::FileCache::FuseReadFileJob>> reads;
    reads.reserve(Reads);
    for (int i = 0; i < Reads; ++i) {
        reads.push_back(ReadAll(session, leaf));
    }
    {
        const std::jthread client([&] {
            FastTransport::TaskQueue::ClientTaskScheduler scheduler(connection, tree);
            for (auto& read : reads) {
                scheduler.Schedule(std::move(read));
            }
        });
        EXPECT_TRUE(WaitForReplies(session, Reads));
    }
    EXPECT_EQ(session.Replies(), Reads);
}

#endif // __linux__
