#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <stop_token>
#include <utility>

#include "ConnectionContext.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "IStatistics.hpp"
#include "SendPool.hpp"
#include "Statistics.hpp"
#include "TestTime.hpp"

namespace FastTransport::Test {

// A connection without a network. Nothing arrives but what Arrive gives: Recv does not wait, as that of
// a closed connection, and what is sent is free again at once.
class FakeConnection : public Protocol::IConnection {
    using IPacket = Protocol::IPacket;

public:
    [[nodiscard]] bool IsConnected() const override { return true; }
    [[nodiscard]] const Protocol::IStatistics& GetStatistics() const override { return _statistics; }
    [[nodiscard]] Protocol::ConnectionContext& GetContext() override { return _context; }
    [[nodiscard]] IPacket::List GetFreeSendPackets(std::stop_token stop) override
    {
        return _sendPool->WaitAndTakeAll(stop, [this] { return IsClosed(); });
    }
    [[nodiscard]] IPacket::List TryGetFreeSendPackets() override { return _sendPool->TakeAll(); }
    [[nodiscard]] std::shared_ptr<Protocol::SendPool> GetSendPool() override { return _sendPool; }
    void Send(IPacket::List&& data) override { _sendPool->GiveBack(std::move(data)); }
    [[nodiscard]] IPacket::List Send2(std::stop_token stop, IPacket::List&& data) override
    {
        Send(std::move(data));
        return GetFreeSendPackets(std::move(stop));
    }
    [[nodiscard]] IPacket::List Recv(std::stop_token /*stop*/, IPacket::List&& freePackets) override
    {
        AddFreeRecvPackets(std::move(freePackets));
        // A job that asks again and again would never end.
        if (++_receives >= MaxReceives) {
            _stop.request_stop();
        }
        return std::exchange(_arrived, {});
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
    void Close() override
    {
        _closed = true;
        // As Connection does.
        (void)_sendPool->CountFree();
        _sendPool->WakeAll();
    }
    [[nodiscard]] bool IsClosed() const override { return _closed; }

    // For the next Recv. Before anything reads the connection, or in the same thread.
    void Arrive(IPacket::List&& packets) { _arrived.splice(std::move(packets)); }
    static constexpr int MaxReceives = 5;
    [[nodiscard]] int CountReceives() const { return _receives; }
    // Requested after MaxReceives.
    [[nodiscard]] std::stop_token GetStop() const { return _stop.get_token(); }
    // The receive packets that came back.
    [[nodiscard]] std::size_t CountReturned()
    {
        const std::scoped_lock lock(_mutex);
        return _returned.size();
    }
    [[nodiscard]] bool WaitForReturned(std::size_t packets)
    {
        std::unique_lock lock(_mutex);
        return _changed.wait_for(lock, TimeLimit(std::chrono::seconds(5)), [&] { return _returned.size() == packets; });
    }

private:
    Protocol::Statistics _statistics;
    Protocol::ConnectionContext _context;
    std::shared_ptr<Protocol::SendPool> _sendPool = std::make_shared<Protocol::SendPool>();
    std::atomic<bool> _closed { false };
    std::atomic<int> _receives { 0 };
    std::stop_source _stop;
    IPacket::List _arrived;
    std::mutex _mutex;
    std::condition_variable _changed;
    IPacket::List _returned;
};

} // namespace FastTransport::Test
