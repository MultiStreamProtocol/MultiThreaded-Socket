#include "FastTransportProtocol.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include "Connection.hpp"
#include "ConnectionAddr.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "IStatistics.hpp"
#include "Socket.hpp"
#include "TestTime.hpp"
#include "UDPQueue.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {

TEST(FastTransportProtocolTest, ConnectDestinationFirst) // NOLINT(readability-function-cognitive-complexity)
{
    std::packaged_task<void(std::stop_token stop)> recvTask([](std::stop_token stop) {
        FastTransportContext dst(ConnectionAddr("127.0.0.1", 11300), FastTransport::Test::PayloadSize());

        int connectionCount = 0;
        static constexpr int ExpectedConnecionCount = 2;
        while (!stop.stop_requested() && connectionCount < ExpectedConnecionCount) {
            const IConnection::Ptr dstConnection = dst.Accept(stop);
            if (dstConnection == nullptr) {
                throw std::runtime_error("Accept return nullptr");
            }

            auto ping = FastTransport::Test::CreateBuffers(1000);
            ping = dstConnection->Recv(stop, std::move(ping));
            auto pong = FastTransport::Test::CreateBuffers(1);
            pong = dstConnection->Send2(stop, std::move(pong));

            connectionCount++;
        }
    });

    const std::shared_future<void> recvReady = recvTask.get_future().share();
    std::jthread recvThread(std::move(recvTask));

    std::packaged_task<void(std::stop_token stop)> sendTask1([recvReady](std::stop_token stop) {
        FastTransportContext src(ConnectionAddr("127.0.0.1", 11100), FastTransport::Test::PayloadSize());
        const ConnectionAddr dstAddr("127.0.0.1", 11300);

        const IConnection::Ptr srcConnection = src.Connect(dstAddr);

        while (!srcConnection->IsConnected() && !stop.stop_requested()) {
            std::this_thread::sleep_for(100ms);
        }

        auto ping = FastTransport::Test::CreateBuffers(1);
        ping = srcConnection->Send2(stop, std::move(ping));

        auto pong = FastTransport::Test::CreateBuffers(1000);
        while (!stop.stop_requested()) {
            pong = srcConnection->Recv(stop, std::move(pong));
            if (!pong.empty()) {
                break;
            }
        }
        // The other side waits for the acknowledgement of the pong, which goes
        // with this context.
        while (!stop.stop_requested() && recvReady.wait_for(10ms) != std::future_status::ready) { }
    });

    auto sendReady1 = sendTask1.get_future();
    std::jthread sendThread1(std::move(sendTask1));

    std::packaged_task<void(std::stop_token stop)> sendTask2([recvReady](std::stop_token stop) {
        FastTransportContext src(ConnectionAddr("127.0.0.1", 11200), FastTransport::Test::PayloadSize());
        const ConnectionAddr dstAddr("127.0.0.1", 11300);

        const IConnection::Ptr srcConnection = src.Connect(dstAddr);

        while (!srcConnection->IsConnected() && !stop.stop_requested()) {
            std::this_thread::sleep_for(100ms);
        }
        auto ping = FastTransport::Test::CreateBuffers(1);
        ping = srcConnection->Send2(stop, std::move(ping));

        auto pong = FastTransport::Test::CreateBuffers(1000);
        while (!stop.stop_requested()) {
            pong = srcConnection->Recv(stop, std::move(pong));
            if (!pong.empty()) {
                break;
            }
        }
        // The other side waits for the acknowledgement of the pong, which goes
        // with this context.
        while (!stop.stop_requested() && recvReady.wait_for(10ms) != std::future_status::ready) { }
    });

    auto sendReady2 = sendTask2.get_future();
    std::jthread sendThread2(std::move(sendTask2));

    static constexpr auto TestTimeout = 10s;
    const auto start = std::chrono::steady_clock::now();

    const auto running = [&recvReady, &sendReady1, &sendReady2] {
        return recvReady.wait_for(100ms) != std::future_status::ready || sendReady2.wait_for(100ms) != std::future_status::ready || sendReady1.wait_for(100ms) != std::future_status::ready;
    };

    while (running()) {
        if (std::chrono::steady_clock::now() - start > TestTimeout) {
            EXPECT_TRUE(!running()) << "Timeout";
            sendThread1.request_stop();
            sendThread2.request_stop();
            recvThread.request_stop();
            break;
        }

        std::this_thread::sleep_for(100ms);
    }

    sendThread1.join();
    sendThread2.join();
    recvThread.join();
}

TEST(FastTransportProtocolTest, ConnectSourceFirst)
{
    static constexpr auto TestTimeout = 10s;

    std::jthread sendThread([](std::stop_token stop) {
        FastTransportContext src(ConnectionAddr("127.0.0.1", 21100), FastTransport::Test::PayloadSize());
        const ConnectionAddr dstAddr("127.0.0.1", 21200);

        const IConnection::Ptr srcConnection = src.Connect(dstAddr);

        const auto start = std::chrono::steady_clock::now();
        while (!srcConnection->IsConnected() && !stop.stop_requested()) {
            if (std::chrono::steady_clock::now() - start > TestTimeout) {
                EXPECT_TRUE(false) << "Timeout waiting - sendThread";
                return;
            }

            std::this_thread::sleep_for(100ms);
        }
    });

    std::jthread recvThread([&sendThread](std::stop_token stop) {
        FastTransportContext dst(ConnectionAddr("127.0.0.1", 21200), FastTransport::Test::PayloadSize());

        const IConnection::Ptr dstConnection = dst.Accept(stop);
        if (dstConnection == nullptr) {
            throw std::runtime_error("Accept return nullptr");
        }

        const auto start = std::chrono::steady_clock::now();
        while (!stop.stop_requested() && sendThread.joinable()) {
            if (std::chrono::steady_clock::now() - start > TestTimeout) {
                EXPECT_TRUE(false) << "Timeout waiting - recvThread";
                return;
            }

            std::this_thread::sleep_for(100ms);
        }
    });

    sendThread.join();
    recvThread.join();
}

TEST(FastTransportProtocolTest, PayloadTest)
{
    static constexpr auto TestTimeout = 10s;

    std::array<IPacket::ElementType, 100> data {};

    for (int i = 0; i < 100; i++) {
        data.at(i) = static_cast<std::byte>(i);
    }

    std::packaged_task<void(std::stop_token stop)> pingTask([&data](std::stop_token stop) {
        FastTransportContext src(ConnectionAddr("127.0.0.1", 21100), FastTransport::Test::PayloadSize());
        const ConnectionAddr dstAddr("127.0.0.1", 21200);

        const IConnection::Ptr srcConnection = src.Connect(dstAddr);

        auto start = std::chrono::steady_clock::now();
        while (!srcConnection->IsConnected() && !stop.stop_requested()) {
            if (std::chrono::steady_clock::now() - start > TestTimeout) {
                EXPECT_TRUE(false) << "Timeout waiting - sendThread";
                return;
            }

            std::this_thread::sleep_for(100ms);
        }

        auto ping = FastTransport::Test::CreateBuffers(1);
        ping.front()->SetPayload(data);
        ping = srcConnection->Send2(stop, std::move(ping));

        auto pong = FastTransport::Test::CreateBuffers(1000);
        start = std::chrono::steady_clock::now();
        while (!stop.stop_requested()) {
            if (std::chrono::steady_clock::now() - start > TestTimeout) {
                EXPECT_TRUE(false) << "Timeout waiting - recvThread";
                return;
            }

            pong = srcConnection->Recv(stop, std::move(pong));
            if (!pong.empty()) {
                const auto payload = pong.front()->GetPayload();
                EXPECT_TRUE(std::ranges::equal(data, payload));
                break;
            }

            std::this_thread::sleep_for(100ms);
        }
    });

    auto ready = pingTask.get_future();
    const std::jthread pingThread(std::move(pingTask));

    std::jthread pongThread([&ready, &data](std::stop_token stop) {
        FastTransportContext dst(ConnectionAddr("127.0.0.1", 21200), FastTransport::Test::PayloadSize());

        const IConnection::Ptr dstConnection = dst.Accept(stop);
        if (dstConnection == nullptr) {
            throw std::runtime_error("Accept return nullptr");
        }

        auto ping = FastTransport::Test::CreateBuffers(1);
        const auto start = std::chrono::steady_clock::now();
        while (!stop.stop_requested()) {
            if (std::chrono::steady_clock::now() - start > TestTimeout) {
                EXPECT_TRUE(false) << "Timeout waiting - recvThread";
                return;
            }

            ping = dstConnection->Recv(stop, std::move(ping));
            if (!ping.empty()) {
                const auto& payload = ping.front()->GetPayload();
                EXPECT_TRUE(std::ranges::equal(data, payload));

                const auto pong = FastTransport::Test::CreateBuffers(1);
                ping.front()->SetPayload(payload);
                ping = dstConnection->Send2(stop, std::move(ping));

                break;
            }

            std::this_thread::sleep_for(100ms);
        }

        const auto status = ready.wait_for(TestTimeout);

        EXPECT_TRUE(status == std::future_status::ready);
    });

    pongThread.join();
}

// Request/response traffic (one small packet each way, as for filesystem
// metadata operations) must not wait for the next send interval of the speed
// controller. It used to drop the quota to 0 after every data packet, so each
// packet waited for the next 25 ms interval: ~30 ms per round trip on loopback.
// Now ~0.3 ms in a release build and ~5 ms under ThreadSanitizer.
TEST(FastTransportProtocolTest, PingPongLatency) // NOLINT(readability-function-cognitive-complexity)
{
    static constexpr int RoundTrips = 100;
    static constexpr auto MaxAverageRoundTrip = 15ms;
    static constexpr auto TestTimeout = 30s;
    static constexpr std::array<IPacket::ElementType, 8> Payload {};

    std::stop_source stopSource;

    std::jthread pongThread([&stopSource](std::stop_token stop) {
        FastTransportContext dst(ConnectionAddr("127.0.0.1", 23200), FastTransport::Test::PayloadSize());
        const IConnection::Ptr dstConnection = dst.Accept(stop);
        if (dstConnection == nullptr) {
            return;
        }
        IPacket::List freePackets = FastTransport::Test::CreateBuffers(10);
        for (int i = 0; i < RoundTrips && !stop.stop_requested() && !stopSource.stop_requested(); ++i) {
            IPacket::List ping;
            while (ping.empty() && !stop.stop_requested() && !stopSource.stop_requested()) {
                ping = dstConnection->Recv(stop, std::exchange(freePackets, IPacket::List()));
            }
            freePackets = FastTransport::Test::CreateBuffers(ping.size());
            dstConnection->Send(std::move(ping)); // echo
        }
        // Destroying the context now could lose the last echo, or the ping it
        // must send again: the other side says when it has everything.
        while (!stop.stop_requested()) {
            std::this_thread::sleep_for(1ms);
        }
    });

    std::chrono::steady_clock::duration elapsed {};
    int completed = 0;
    {
        FastTransportContext src(ConnectionAddr("127.0.0.1", 23100), FastTransport::Test::PayloadSize());
        const IConnection::Ptr srcConnection = src.Connect(ConnectionAddr("127.0.0.1", 23200));
        const auto deadline = std::chrono::steady_clock::now() + TestTimeout;
        while (!srcConnection->IsConnected() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(10ms);
        }

        // Recv has no timeout of its own: without this a lost packet hangs the
        // test instead of failing it.
        const std::jthread watchdog([&stopSource, deadline](std::stop_token stop) {
            while (!stop.stop_requested() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(10ms);
            }
            stopSource.request_stop();
        });

        IPacket::List freePackets = FastTransport::Test::CreateBuffers(10);
        const auto start = std::chrono::steady_clock::now();
        for (; completed < RoundTrips && std::chrono::steady_clock::now() < deadline; ++completed) {
            IPacket::List ping = FastTransport::Test::CreateBuffers(1);
            ping.front()->SetPayload(Payload);
            srcConnection->Send(std::move(ping));

            IPacket::List pong;
            while (pong.empty() && std::chrono::steady_clock::now() < deadline) {
                pong = srcConnection->Recv(stopSource.get_token(), std::exchange(freePackets, IPacket::List()));
            }
            if (pong.empty()) {
                break;
            }
            freePackets = std::move(pong);
        }
        elapsed = std::chrono::steady_clock::now() - start;
        stopSource.request_stop();
        pongThread.request_stop();
        pongThread.join();
    }

    ASSERT_EQ(completed, RoundTrips);
    const auto average = elapsed / RoundTrips;
    std::cout << "[latency] average round trip: " << std::chrono::duration_cast<std::chrono::microseconds>(average).count() << " us\n";
    EXPECT_LT(average, MaxAverageRoundTrip);
}

// Bulk data in both directions at once, as when a filesystem client writes
// files while it reads others. Each side must receive everything the other
// sent.
TEST(FastTransportProtocolTest, BidirectionalBulkTransfer) // NOLINT(readability-function-cognitive-complexity)
{
    static constexpr std::size_t PacketsPerSide = 100000;
    static constexpr std::size_t Batch = 1000;
    static constexpr auto TestTimeout = 60s;

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(TestTimeout);
    std::atomic<std::size_t> receivedBySource { 0 };
    std::atomic<std::size_t> receivedByDestination { 0 };

    // Both sides are done when each has all the packets of the other. A side
    // must keep its connection until then: its own packets may still need a
    // retransmit.
    auto bothDone = [&] { return receivedBySource >= PacketsPerSide && receivedByDestination >= PacketsPerSide; };

    // Sends PacketsPerSide packets and, on another thread, receives until the
    // other side's PacketsPerSide arrived.
    auto run = [&deadline, &bothDone](std::stop_token stop, const IConnection::Ptr& connection, std::atomic<std::size_t>& received) {
        std::jthread receiver([&](std::stop_token receiverStop) {
            IPacket::List freePackets = FastTransport::Test::CreateBuffers(Batch);
            while (received < PacketsPerSide && !receiverStop.stop_requested() && std::chrono::steady_clock::now() < deadline) {
                IPacket::List packets = connection->Recv(receiverStop, std::move(freePackets));
                received += packets.size();
                freePackets = std::move(packets);
                if (freePackets.empty()) {
                    freePackets = FastTransport::Test::CreateBuffers(Batch);
                }
            }
        });
        for (std::size_t sent = 0; sent < PacketsPerSide && !stop.stop_requested() && std::chrono::steady_clock::now() < deadline; sent += Batch) {
            IPacket::List packets = FastTransport::Test::CreateBuffers(Batch);
            for (auto& packet : packets) {
                packet->SetPayloadSize(FastTransport::Test::PayloadSize());
            }
            connection->Send(std::move(packets));
        }
        while (!bothDone() && !stop.stop_requested() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(10ms);
        }
        receiver.request_stop();
    };

    std::jthread destinationThread([&](std::stop_token stop) {
        FastTransportContext destination(ConnectionAddr("127.0.0.1", 23400), FastTransport::Test::PayloadSize());
        const IConnection::Ptr connection = destination.Accept(stop);
        if (connection != nullptr) {
            run(stop, connection, receivedByDestination);
        }
    });

    {
        FastTransportContext source(ConnectionAddr("127.0.0.1", 23300), FastTransport::Test::PayloadSize());
        const IConnection::Ptr connection = source.Connect(ConnectionAddr("127.0.0.1", 23400));
        while (!connection->IsConnected() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(10ms);
        }
        const std::stop_source stopSource;
        run(stopSource.get_token(), connection, receivedBySource);
        while (receivedByDestination < PacketsPerSide && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(10ms);
        }
        destinationThread.request_stop();
        destinationThread.join();
    }

    EXPECT_EQ(receivedBySource, PacketsPerSide);
    EXPECT_EQ(receivedByDestination, PacketsPerSide);
}

namespace {
    struct BadPacket {
        std::size_t payloadSize; // what the header says
        std::size_t receivedSize;
    } __attribute__((aligned(16)));

    IPacket::List MakeReceived(PacketType type, const ConnectionAddr& from, ConnectionID source, ConnectionID destination)
    {
        IPacket::List packets = FastTransport::Test::CreateBuffers(1);
        const auto& packet = packets.front();
        packet->SetMagic();
        packet->SetPacketType(type);
        packet->SetAddr(from);
        packet->SetSrcConnectionID(source);
        packet->SetDstConnectionID(destination);
        packet->SetPayloadSize(0);
        return packets;
    }
} // namespace

// The payload size of a packet was believed, so what follows the buffer in memory was
// read as its data, or what an earlier packet had left in the buffer.
TEST(FastTransportProtocolTest, BadPacketsAreDroppedAndComeBack)
{
    static constexpr auto TestTimeout = 10s;
    static constexpr ConnectionID PeerID = 7;

    FastTransportContext context(ConnectionAddr("127.0.0.1", 26100), FastTransport::Test::PayloadSize());
    const ConnectionAddr peer("127.0.0.1", 26110);
    EXPECT_EQ(context.OnReceive(MakeReceived(PacketType::Syn, peer, PeerID, 0)).size(), 1U);
    const std::stop_source stopSource;
    const auto connection = std::dynamic_pointer_cast<Connection>(context.Accept(stopSource.get_token()));
    ASSERT_NE(connection, nullptr);
    const IStatistics& statistics = connection->GetStatistics();
    const ConnectionID connectionID = connection->GetConnectionKey().GetID();

    const std::vector<BadPacket> badPackets {
        { .payloadSize = 65535, .receivedSize = 1400 },
        { .payloadSize = 0, .receivedSize = 4 },
        { .payloadSize = 1000, .receivedSize = 100 },
    };
    std::uint64_t dropped = 0;
    for (const auto& bad : badPackets) {
        auto packets = MakeReceived(PacketType::Data, peer, PeerID, connectionID);
        packets.front()->SetPayloadSize(bad.payloadSize);
        packets.front()->SetReceivedSize(bad.receivedSize);
        const IPacket* const packet = packets.front().get();

        auto freePackets = context.OnReceive(std::move(packets));
        ASSERT_EQ(freePackets.size(), 1U) << "payload size " << bad.payloadSize;
        EXPECT_EQ(freePackets.front().get(), packet);
        EXPECT_EQ(statistics.GetDroppedPackets(), ++dropped);
        EXPECT_EQ(statistics.GetReceivedPackets(), 0U);
    }

    // The same through the socket.
    Socket socket(peer, FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    socket.Init();
    const std::array<std::byte, 4> datagram {};
    ++dropped;
    ASSERT_EQ(socket.SendTo(datagram, ConnectionAddr("127.0.0.1", 26100)), static_cast<int>(datagram.size()));
    const auto deadline = std::chrono::steady_clock::now() + TestTimeout;
    while (statistics.GetDroppedPackets() < dropped && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    EXPECT_EQ(statistics.GetDroppedPackets(), dropped);
    EXPECT_EQ(statistics.GetReceivedPackets(), 0U);
}

} // namespace FastTransport::Protocol
