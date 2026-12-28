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

#include "CacheIndex.hpp"
#include "ClientMessageTypeReadJob.hpp"
#include "ClientTaskScheduler.hpp"
#include "ConnectionContext.hpp"
#include "DiskJob.hpp"
#include "FakeSession.hpp"
#include "FileCache/StoreBlockJob.hpp"
#include "FileCache/WriteFileCacheJob.hpp"
#include "FileSystem/ResponseInFuseNetworkJob.hpp"
#include "FileTree.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "IStatistics.hpp"
#include "ITaskScheduler.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "SendPool.hpp"
#include "Statistics.hpp"
#include "TestTime.hpp"
#include "UDPQueue.hpp"

namespace {

using FastTransport::Protocol::ConnectionContext;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::IStatistics;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::SendPool;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::ITaskScheduler;
using FastTransport::TaskQueue::ResponseInFuseNetworkJob;
using FastTransport::Test::FakeSession;

// The application has all the receive packets: nothing arrives until it gives some back.
class FullConnection : public FastTransport::Protocol::IConnection {
public:
    FullConnection() { _sendPool->GiveBack(UDPQueue::CreateBuffers(100)); }

    [[nodiscard]] bool IsConnected() const override { return true; }
    [[nodiscard]] const IStatistics& GetStatistics() const override { return _statistics; }
    [[nodiscard]] ConnectionContext& GetContext() override { return _context; }
    [[nodiscard]] IPacket::List GetFreeSendPackets(std::stop_token /*stop*/) override { return _sendPool->TakeAll(); }
    [[nodiscard]] IPacket::List TryGetFreeSendPackets() override { return _sendPool->TakeAll(); }
    [[nodiscard]] std::shared_ptr<SendPool> GetSendPool() override { return _sendPool; }
    void Send(IPacket::List&& data) override { _sendPool->GiveBack(std::move(data)); }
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
    MessageWriter writer(UDPQueue::CreateBuffers(2));
    writer.SetId(requestId);
    writer << type << requestId << error;
    return writer.GetWritedPackets();
}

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
    scheduler.ScheduleCacheTreeJob(std::make_unique<FastTransport::FileCache::WriteFileCacheJob>(0, 0, 0, UDPQueue::CreateBuffers(10), nullptr, 0));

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

// The process went on with a mount that hangs.
TEST(TaskSchedulerTest, ReaderThatFailsEndsTheProcess)
{
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(ReadFromBrokenConnection(), testing::KilledBySignal(SIGABRT), "receive failed");
}

#endif // __linux__
