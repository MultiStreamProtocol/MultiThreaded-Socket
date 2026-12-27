#include <gtest/gtest.h>

#ifdef __linux__

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <mutex>
#include <stop_token>
#include <utility>

#include "ClientMessageTypeReadJob.hpp"
#include "ClientTaskScheduler.hpp"
#include "ConnectionContext.hpp"
#include "FileCache/WriteFileCacheJob.hpp"
#include "FileTree.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "IStatistics.hpp"
#include "SendPool.hpp"
#include "Statistics.hpp"
#include "TestTime.hpp"
#include "UDPQueue.hpp"

namespace {

using FastTransport::Protocol::ConnectionContext;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::IStatistics;
using FastTransport::Protocol::SendPool;
using FastTransport::Protocol::UDPQueue;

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
        _changed.wait(lock, stop, [] { return false; });
        return {};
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
    IPacket::List _returned;
};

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

#endif // __linux__
