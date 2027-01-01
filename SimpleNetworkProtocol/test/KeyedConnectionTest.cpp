#include "FastTransportProtocol.hpp"
#include "TestConnection.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <stop_token>
#include <thread>
#include <utility>

#include "Connection.hpp"
#include "ConnectionAddr.hpp"
#include "ConnectionEvents.hpp"
#include "ConnectionState.hpp"
#include "HeaderTypes.hpp"
#include "IConnection.hpp"
#include "IConnectionState.hpp"
#include "IPacket.hpp"
#include "IncomingSyns.hpp"
#include "PacketNumber.hpp"
#include "RecvQueue.hpp"

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

namespace {
    constexpr auto Timeout = 10s;
    // Longer than a SYN takes on loopback, and than the time after which it is repeated.
    constexpr auto NothingComes = 1500ms;

    class NullConnectionEvents : public ConnectionEvents {
    public:
        void OnSendPacket() override { }
    };

    template <class Condition>
    bool WaitUntil(const Condition& condition)
    {
        const auto end = std::chrono::steady_clock::now() + Timeout;
        while (!condition()) {
            if (std::chrono::steady_clock::now() > end) {
                return false;
            }
            std::this_thread::sleep_for(5ms);
        }
        return true;
    }

    IConnection::Ptr AcceptFor(FastTransportContext& context, std::chrono::milliseconds time)
    {
        std::stop_source stop;
        const std::jthread timer([&stop, time](const std::stop_token& done) {
            const auto end = std::chrono::steady_clock::now() + time;
            while (!done.stop_requested() && std::chrono::steady_clock::now() < end) {
                std::this_thread::sleep_for(5ms);
            }
            stop.request_stop();
        });
        return context.Accept(stop.get_token());
    }

    IPacket::Ptr MakePacket(PacketType type, ConnectionID source, std::span<const std::byte> payload)
    {
        auto packet = std::move(FastTransport::Test::CreateBuffers(1).front());
        packet->SetMagic();
        packet->SetPacketType(type);
        packet->SetSrcConnectionID(source);
        packet->SetDstConnectionID(1);
        packet->SetSeqNumber(ToWire(FirstPacketNumber));
        packet->SetPayload(payload);
        return packet;
    }

    // The one packet the connection has to send.
    IPacket::Ptr TakePacket(Connection& connection)
    {
        connection.Run();
        auto packets = connection.GetPacketsToSend();
        return packets.size() == 1 ? std::move(packets.front().GetPacket()) : nullptr;
    }
} // namespace

TEST(KeyedConnectionTest, BothSidesHaveTheSameSecret)
{
    FastTransportContext client(ConnectionAddr("127.0.0.1", 27000), FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    FastTransportContext server(ConnectionAddr("127.0.0.1", 27010), FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    const auto serverSide = server.Connect(ConnectionAddr("127.0.0.1", 27000));
    const auto clientSide = AcceptFor(client, Timeout);
    ASSERT_NE(clientSide, nullptr);
    ASSERT_TRUE(WaitUntil([&] { return serverSide->IsConnected(); }));
    const auto secret = serverSide->TakeSecret();
    ASSERT_TRUE(secret);
    EXPECT_EQ(clientSide->TakeSecret(), secret);
    EXPECT_FALSE(serverSide->TakeSecret()) << "it is kept, and opens all that was recorded";
    EXPECT_FALSE(clientSide->TakeSecret());
}

TEST(KeyedConnectionTest, StrangersAreNotAccepted)
{
    FastTransportContext client(ConnectionAddr("127.0.0.1", 27020), FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    FastTransportContext wrongKey(ConnectionAddr("127.0.0.1", 27030), FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('b'));
    FastTransportContext noKey(ConnectionAddr("127.0.0.1", 27040), FastTransport::Test::PayloadSize());
    const auto first = wrongKey.Connect(ConnectionAddr("127.0.0.1", 27020));
    const auto second = noKey.Connect(ConnectionAddr("127.0.0.1", 27020));
    EXPECT_EQ(AcceptFor(client, NothingComes), nullptr);
    EXPECT_EQ(client.GetConnectionCount(), 0U);
    EXPECT_FALSE(first->IsConnected());
    EXPECT_FALSE(second->IsConnected());
}

// The side that connects does not take the first one that answers either.
TEST(KeyedConnectionTest, AnAnswerWithoutTheKeyIsIgnored)
{
    FastTransportContext client(ConnectionAddr("127.0.0.1", 27050), FastTransport::Test::PayloadSize());
    FastTransportContext server(ConnectionAddr("127.0.0.1", 27060), FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    const auto serverSide = server.Connect(ConnectionAddr("127.0.0.1", 27050));
    const auto clientSide = AcceptFor(client, Timeout);
    ASSERT_NE(clientSide, nullptr);
    std::this_thread::sleep_for(NothingComes);
    EXPECT_FALSE(serverSide->IsConnected());
    EXPECT_FALSE(serverSide->TakeSecret());
}

// A program without the key must not end the session, one with it may.
TEST(KeyedConnectionTest, OnlyAProgramWithTheKeyBeginsANewSession)
{
    const ConnectionAddr clientAddress("127.0.0.1", 27070);
    const ConnectionAddr serverAddress("127.0.0.1", 27080);
    FastTransportContext client(clientAddress, FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    auto server = std::make_unique<FastTransportContext>(serverAddress, FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    auto serverSide = server->Connect(clientAddress);
    const auto clientSide = AcceptFor(client, Timeout);
    ASSERT_NE(clientSide, nullptr);
    clientSide->ExpectRestart();
    const auto secret = clientSide->TakeSecret();

    serverSide.reset();
    server.reset();
    server = std::make_unique<FastTransportContext>(serverAddress, FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('b'));
    serverSide = server->Connect(clientAddress);
    std::this_thread::sleep_for(NothingComes);
    EXPECT_FALSE(clientSide->IsLost());

    serverSide.reset();
    server.reset();
    server = std::make_unique<FastTransportContext>(serverAddress, FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    serverSide = server->Connect(clientAddress);
    ASSERT_TRUE(WaitUntil([&] { return clientSide->IsLost(); }));
    const std::stop_source stop;
    ASSERT_TRUE(clientSide->Restart(stop.get_token()));
    ASSERT_TRUE(WaitUntil([&] { return serverSide->IsConnected(); }));
    const auto next = serverSide->TakeSecret();
    ASSERT_TRUE(next);
    EXPECT_EQ(clientSide->TakeSecret(), next);
    EXPECT_NE(next, secret);
}

TEST(KeyedConnectionTest, TheAcceptingSideStartsAnew)
{
    const ConnectionAddr clientAddress("127.0.0.1", 27090);
    auto client = std::make_unique<FastTransportContext>(clientAddress, FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    FastTransportContext server(ConnectionAddr("127.0.0.1", 27100), FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    const auto serverSide = server.Connect(clientAddress);
    serverSide->ExpectRestart();
    auto clientSide = AcceptFor(*client, Timeout);
    ASSERT_NE(clientSide, nullptr);
    ASSERT_TRUE(WaitUntil([&] { return serverSide->IsConnected(); }));
    const auto secret = serverSide->TakeSecret();

    clientSide.reset();
    client.reset();
    client = std::make_unique<FastTransportContext>(clientAddress, FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    ASSERT_TRUE(WaitUntil([&] { return serverSide->IsLost(); }));
    const std::stop_source stop;
    ASSERT_TRUE(serverSide->Restart(stop.get_token()));
    EXPECT_FALSE(serverSide->TakeSecret()) << "not that of the last session";
    clientSide = AcceptFor(*client, Timeout);
    ASSERT_NE(clientSide, nullptr);
    ASSERT_TRUE(WaitUntil([&] { return serverSide->IsConnected(); }));
    const auto next = serverSide->TakeSecret();
    ASSERT_TRUE(next);
    EXPECT_EQ(clientSide->TakeSecret(), next);
    EXPECT_NE(next, secret);
}

// The SYN-ACK got lost, the other side is connected and sends. Its packets do not have the
// secret, and must not put off the next SYN either.
TEST(KeyedConnectionTest, ALostAnswerIsAskedForAgain)
{
    constexpr ConnectionID Own = 1;
    constexpr ConnectionID Peer = 2;
    const ConnectionAddr address("127.0.0.1", 27110);
    NullConnectionEvents events;
    Connection connection(ConnectionState::SendingSynState, address, Own, events);
    connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    connection.SetInstance(5);
    connection.SetKeys(FastTransport::Test::MakeKeys('a'));
    const auto syn = TakePacket(connection);
    ASSERT_NE(syn, nullptr);

    IncomingSyn incoming { .address = address, .peer = Own, .instance = syn->GetSeqNumber() };
    std::ranges::copy(syn->GetPayload(), incoming.hello.begin());
    const auto accepted = ListenState::Listen(incoming, Peer, events, FastTransport::Test::MakeKeys('a'), FastTransport::Protocol::RecvQueue::DefaultSlots);
    ASSERT_NE(accepted, nullptr);
    accepted->SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    ASSERT_NE(TakePacket(*accepted), nullptr) << "the SYN-ACK that gets lost";

    IPacket::Ptr again;
    ASSERT_TRUE(WaitUntil([&] {
        for (const PacketType type : { PacketType::Data, PacketType::Sack }) {
            EXPECT_EQ(connection.OnRecvPackets(MakePacket(type, Peer, {})).size(), 1U);
        }
        EXPECT_FALSE(connection.IsConnected());
        again = TakePacket(connection);
        return again != nullptr;
    }));
    ASSERT_EQ(again->GetPacketType(), PacketType::Syn);

    EXPECT_EQ(accepted->OnRecvPackets(std::move(again)).size(), 1U);
    auto answer = TakePacket(*accepted);
    ASSERT_NE(answer, nullptr);
    ASSERT_EQ(answer->GetPacketType(), PacketType::SynAck);
    (void)connection.OnRecvPackets(std::move(answer));
    EXPECT_TRUE(connection.IsConnected());
    const auto secret = connection.TakeSecret();
    ASSERT_TRUE(secret);
    EXPECT_EQ(accepted->TakeSecret(), secret);
}

} // namespace FastTransport::Protocol
