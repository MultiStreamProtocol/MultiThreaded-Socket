#include "IConnectionState.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <net/if.h>
#include <netinet/in.h>
#include <sched.h>
#include <span>
#include <stop_token>
#include <string>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "Connection.hpp"
#include "ConnectionAddr.hpp"
#include "ConnectionEvents.hpp"
#include "FastTransportProtocol.hpp"
#include "HeaderTypes.hpp"
#include "IConnection.hpp"
#include "IRecvQueue.hpp"
#include "IncomingSyns.hpp"
#include "LockedList.hpp"
#include "PacketNumber.hpp"
#include "RecvQueue.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {

namespace {
    class NullConnectionEvents : public ConnectionEvents {
    public:
        void OnSendPacket() override { }
    };

    constexpr auto TestTimeout = 10s;

    std::unordered_map<ConnectionState, std::unique_ptr<IConnectionState>> GetStates()
    {
        std::unordered_map<ConnectionState, std::unique_ptr<IConnectionState>> states;
        states.emplace(ConnectionState::ClosedState, std::make_unique<ClosedState>());
        states.emplace(ConnectionState::ClosingState, std::make_unique<ClosingState>());
        states.emplace(ConnectionState::DataState, std::make_unique<DataState>());
        states.emplace(ConnectionState::SendingSynAckState, std::make_unique<SendingSynAckState>());
        states.emplace(ConnectionState::SendingSynState, std::make_unique<SendingSynState>());
        states.emplace(ConnectionState::WaitingSynAckState, std::make_unique<WaitingSynAckState>());
        return states;
    }

    IncomingSyn ToIncomingSyn(const IPacket& packet)
    {
        EXPECT_EQ(packet.GetPacketType(), PacketType::Syn);
        return { .address = packet.GetDstAddr(), .peer = packet.GetSrcConnectionID(), .instance = packet.GetSeqNumber() };
    }

    OutgoingPacket::List GetSendPackets(Connection& connection)
    {
        const auto timeout = std::chrono::steady_clock::now() + TestTimeout;
        OutgoingPacket::List packets;
        while (timeout > std::chrono::steady_clock::now()) {
            packets = connection.GetPacketsToSend();
            if (!packets.empty()) {
                break;
            }

            std::this_thread::sleep_for(100ms);
        }

        EXPECT_TRUE(timeout > std::chrono::steady_clock::now()) << "Timeout waiting for send packets";

        return packets;
    }
} // namespace

TEST(ConnectionStateTest, ConnectionState)
{
    auto states = GetStates();

    const ConnectionAddr destinationAddress;
    const ConnectionID sourceID = 1;
    auto sourceState = ConnectionState::SendingSynState;
    NullConnectionEvents events;
    Connection connection(sourceState, destinationAddress, sourceID, events);
    connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    sourceState = states[sourceState]->SendPackets(connection);
    EXPECT_EQ(sourceState, ConnectionState::WaitingSynAckState);
    auto packets = GetSendPackets(connection);

    EXPECT_EQ(packets.size(), 1);
    EXPECT_EQ(packets.front().GetPacket()->GetPacketType(), PacketType::Syn);

    const ConnectionID destinationID = 1;
    const auto destinationConnection = ListenState::Listen(ToIncomingSyn(*packets.front().GetPacket()), destinationID, events, nullptr, FastTransport::Protocol::RecvQueue::DefaultSlots);
    EXPECT_EQ(destinationConnection != nullptr, true);
    destinationConnection->SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    auto destinationState = ConnectionState::SendingSynAckState;

    destinationState = states[destinationState]->SendPackets(*destinationConnection);
    EXPECT_EQ(destinationState, ConnectionState::DataState);

    {
        auto packets = GetSendPackets(*destinationConnection);
        auto [nextState, freePackets] = states[sourceState]->OnRecvPackets(std::move(packets.front().GetPacket()), connection);
        sourceState = nextState;
        EXPECT_EQ(sourceState, ConnectionState::DataState);
    }
}

TEST(ConnectionStateTest, ConnectionStateDropSynPacket)
{
    auto states = GetStates();

    const ConnectionAddr destinationAddress;
    const ConnectionID sourceID = 1;
    auto sourceState = ConnectionState::SendingSynState;
    NullConnectionEvents events2;
    Connection connection(sourceState, destinationAddress, sourceID, events2);
    connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    sourceState = states[sourceState]->SendPackets(connection);
    EXPECT_EQ(sourceState, ConnectionState::WaitingSynAckState);

    auto packets = GetSendPackets(connection);

    EXPECT_EQ(packets.size(), 1);
    EXPECT_EQ(packets.front().GetPacket()->GetPacketType(), PacketType::Syn);

    {
        sourceState = states[sourceState]->OnTimeOut(connection);
        EXPECT_EQ(sourceState, ConnectionState::SendingSynState);
    }

    {
        sourceState = states[sourceState]->SendPackets(connection);
        EXPECT_EQ(sourceState, ConnectionState::WaitingSynAckState);

        packets = GetSendPackets(connection);

        EXPECT_EQ(packets.size(), 1);
        EXPECT_EQ(packets.front().GetPacket()->GetPacketType(), PacketType::Syn);
    }

    const ConnectionID destinationID = 1;
    const auto destinationConnection = ListenState::Listen(ToIncomingSyn(*packets.front().GetPacket()), destinationID, events2, nullptr, FastTransport::Protocol::RecvQueue::DefaultSlots);
    EXPECT_EQ(destinationConnection != nullptr, true);
    destinationConnection->SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    auto destinationState = ConnectionState::SendingSynAckState;

    {
        destinationState = states[destinationState]->SendPackets(*destinationConnection);
        EXPECT_EQ(destinationState, ConnectionState::DataState);

        packets = GetSendPackets(*destinationConnection);

        EXPECT_EQ(packets.size(), 1);
        EXPECT_EQ(packets.front().GetPacket()->GetPacketType(), PacketType::SynAck);
    }

    {
        auto [nextState, freePackets] = states[sourceState]->OnRecvPackets(std::move(packets.front().GetPacket()), connection);
        sourceState = nextState;
        EXPECT_EQ(sourceState, ConnectionState::DataState);
    }
}

// Regression: the send thread stored the state SendPackets returned over the
// one the receive thread had just set. The SYN-ACK was lost that way: the
// connection stayed in WaitingSynAckState, sent SYN every 30 s and never any
// data, while the other side was connected.
TEST(ConnectionStateTest, SynAckArrivesWhileTheConnectionRuns)
{
    constexpr int Attempts = 30; // without the fix every third one is stuck
    NullConnectionEvents events;
    int stuck = 0;
    for (int attempt = 0; attempt < Attempts; ++attempt) {
        Connection connection(ConnectionState::WaitingSynAckState, ConnectionAddr(), 1, events);
        connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
        auto synAck = std::move(FastTransport::Test::CreateBuffers(1).front());
        synAck->SetMagic();
        synAck->SetPacketType(PacketType::SynAck);
        synAck->SetSrcConnectionID(2);
        synAck->SetPayload(std::span<IPacket::ElementType>());

        std::atomic<bool> running { false };
        std::jthread sendThread([&](const std::stop_token& stop) {
            while (!stop.stop_requested()) {
                connection.Run();
                running = true;
            }
        });
        while (!running) {
            std::this_thread::yield();
        }
        (void)connection.OnRecvPackets(std::move(synAck));
        sendThread.request_stop();
        sendThread.join();
        ASSERT_TRUE(connection.IsConnected());

        connection.Send(FastTransport::Test::CreateBuffers(1));
        connection.Run();
        // Only DataState takes the user's data to send it.
        stuck += connection.GetSendUserData().Empty() ? 0 : 1;
    }
    EXPECT_EQ(stuck, 0) << "of " << Attempts;
}

// The headers are written when the message is given, maybe before the other side is
// known. The packets also tell who sent them, so that they find the way back.
TEST(ConnectionStateTest, MessageGivenBeforeTheSynAckReachesTheOtherSide)
{
    constexpr ConnectionID Own = 1;
    constexpr ConnectionID Peer = 2;
    const ConnectionAddr address("127.0.0.1", 11100);
    NullConnectionEvents events;
    const Connection other(ConnectionState::WaitingSynAckState, address, Own + 1, events);
    Connection connection(ConnectionState::WaitingSynAckState, address, Own, events);
    connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    connection.Send(FastTransport::Test::CreateBuffers(3));
    connection.SendUrgent(connection.GetSession(), FastTransport::Test::CreateBuffers(2));

    auto synAck = std::move(FastTransport::Test::CreateBuffers(1).front());
    synAck->SetMagic();
    synAck->SetPacketType(PacketType::SynAck);
    synAck->SetSrcConnectionID(Peer);
    synAck->SetPayload(std::span<IPacket::ElementType>());
    (void)connection.OnRecvPackets(std::move(synAck));
    connection.Send(FastTransport::Test::CreateBuffers(1));
    connection.Run();

    std::size_t data = 0;
    for (auto& outgoing : connection.GetPacketsToSend()) {
        const auto& packet = outgoing.GetPacket();
        data += packet->GetPacketType() == PacketType::Data ? 1 : 0;
        EXPECT_EQ(packet->GetDstConnectionID(), Peer);
        EXPECT_EQ(packet->GetSrcConnectionID(), Own);
        EXPECT_EQ(packet->GetDstAddr(), address);
        EXPECT_EQ(outgoing.GetSender(), connection.GetNumber());
        EXPECT_NE(outgoing.GetSender(), other.GetNumber());
    }
    EXPECT_EQ(data, 6U);
}

// Regression: AddFreeSendPackets did not wake a Send2 waiting for free
// packets, so packets handed back that way were never seen by it.
TEST(ConnectionStateTest, AddFreeSendPacketsWakesSend2)
{
    const ConnectionAddr destinationAddress;
    NullConnectionEvents events;
    Connection connection(ConnectionState::SendingSynState, destinationAddress, 1, events);

    std::stop_source stop;
    auto waiter = std::async(std::launch::async, [&connection, &stop] {
        return connection.Send2(stop.get_token(), IPacket::List()).size();
    });
    // Let Send2 start waiting.
    std::this_thread::sleep_for(100ms);
    connection.AddFreeSendPackets(FastTransport::Test::CreateBuffers(3));

    const bool woken = waiter.wait_for(TestTimeout) == std::future_status::ready;
    EXPECT_TRUE(woken) << "Send2 kept waiting after AddFreeSendPackets";
    if (!woken) {
        stop.request_stop();
    }
    EXPECT_EQ(waiter.get(), woken ? 3U : 0U);
}

namespace {
    IPacket::Ptr MakePacket(PacketType type, ConnectionID source, ConnectionID destination)
    {
        auto packet = std::move(FastTransport::Test::CreateBuffers(1).front());
        packet->SetMagic();
        packet->SetPacketType(type);
        packet->SetSrcConnectionID(source);
        packet->SetDstConnectionID(destination);
        packet->SetPayload(std::span<IPacket::ElementType>());
        return packet;
    }

    // The state, and how many of the packet types it has no use for.
    class EveryPacketTypeTest : public testing::TestWithParam<std::pair<ConnectionState, std::uint64_t>> { };
} // namespace

// Regression: a packet in a state that did not expect any threw an exception on the
// receive thread, which ended the process.
TEST_P(EveryPacketTypeTest, ComesBack)
{
    const auto& [state, expectedDrops] = GetParam();
    NullConnectionEvents events;
    std::uint64_t dropped = 0;
    for (const PacketType type : { PacketType::None, PacketType::Syn, PacketType::Ack, PacketType::SynAck, PacketType::Data, PacketType::Sack, PacketType::Fin, PacketType::Close }) {
        SCOPED_TRACE(static_cast<int>(type));
        Connection connection(state, ConnectionAddr(), 1, events);
        connection.SetDestinationID(2);
        auto packet = MakePacket(type, 2, 1);
        packet->SetSeqNumber(ToWire(FirstPacketNumber));
        const IPacket* const sent = packet.get();

        IPacket::List returned = connection.OnRecvPackets(std::move(packet));
        if (returned.empty()) {
            // Taken as data: it comes back from the application.
            connection.ProcessRecvPackets();
            IPacket::List data;
            connection.GetRecvQueue().GetUserData().LockedSwap(data);
            connection.AddFreeRecvPackets(std::move(data));
            returned = connection.GetFreeRecvPackets();
        }
        ASSERT_EQ(returned.size(), 1U);
        EXPECT_EQ(returned.front().get(), sent);
        dropped += connection.GetStatistics().GetDroppedPackets();
    }
    EXPECT_EQ(dropped, expectedDrops);
}

INSTANTIATE_TEST_SUITE_P(ConnectionStateTest, EveryPacketTypeTest,
    testing::Values(
        std::pair { ConnectionState::SendingSynState, std::uint64_t { 8 } },
        // Not SynAck, Data and Sack.
        std::pair { ConnectionState::WaitingSynAckState, std::uint64_t { 5 } },
        // Not Syn.
        std::pair { ConnectionState::SendingSynAckState, std::uint64_t { 7 } },
        // Not Syn, SynAck, Data and Sack.
        std::pair { ConnectionState::DataState, std::uint64_t { 4 } },
        std::pair { ConnectionState::ClosingState, std::uint64_t { 8 } },
        std::pair { ConnectionState::ClosedState, std::uint64_t { 8 } }));

// Regression: between Restart and the next run of the send thread, a packet of the old
// session ended the process.
TEST(ConnectionStateTest, LatePacketAfterARestartIsIgnored)
{
    NullConnectionEvents events;
    Connection connection(ConnectionState::SendingSynState, ConnectionAddr(), 1, events);
    connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    connection.ExpectRestart();
    connection.Run();
    // The send side drains only when the UDPQueue holds none of its packets.
    connection.ProcessSentPackets(connection.GetPacketsToSend());
    (void)connection.OnRecvPackets(MakePacket(PacketType::SynAck, 2, 1));
    connection.OnReset(2);
    ASSERT_TRUE(connection.IsLost());
    connection.Run();
    connection.ProcessRecvPackets();
    const std::stop_source stop;
    ASSERT_TRUE(connection.Restart(stop.get_token()));

    auto late = MakePacket(PacketType::Data, 2, 1);
    late->SetSeqNumber(ToWire(FirstPacketNumber));
    EXPECT_EQ(connection.OnRecvPackets(std::move(late)).size(), 1U);
    EXPECT_EQ(connection.GetStatistics().GetDroppedPackets(), 1U);
    EXPECT_EQ(connection.GetStatistics().GetReceivedPackets(), 0U);
    EXPECT_FALSE(connection.IsConnected());
    EXPECT_EQ(connection.GetDestinationID(), 0);

    connection.Run();
    auto packets = connection.GetPacketsToSend();
    ASSERT_EQ(packets.size(), 1U);
    EXPECT_EQ(packets.front().GetPacket()->GetPacketType(), PacketType::Syn);
    (void)connection.OnRecvPackets(MakePacket(PacketType::SynAck, 3, 1));
    EXPECT_TRUE(connection.IsConnected());
    EXPECT_EQ(connection.GetDestinationID(), 3);
}

TEST(ConnectionStateTest, PacketOfAnEarlierSessionIsCounted)
{
    NullConnectionEvents events;
    Connection connection(ConnectionState::DataState, ConnectionAddr(), 1, events);
    connection.SetDestinationID(2);
    auto late = MakePacket(PacketType::Data, 9, 1);
    late->SetSeqNumber(ToWire(FirstPacketNumber));
    EXPECT_EQ(connection.OnRecvPackets(std::move(late)).size(), 1U);
    EXPECT_EQ(connection.GetStatistics().GetDroppedPackets(), 1U);
    EXPECT_EQ(connection.GetStatistics().GetReceivedPackets(), 0U);
}

// Each packet used to be acknowledged for itself: the send thread did little else.
TEST(ConnectionStateTest, PacketsThatCameTogetherGetOneAcknowledgement)
{
    constexpr std::size_t Count = 5;
    NullConnectionEvents events;
    Connection connection(ConnectionState::DataState, ConnectionAddr(), 1, events);
    connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    connection.SetDestinationID(2);
    IPacket::List packets;
    for (const std::size_t number : { 2U, 0U, 1U, 4U, 3U }) {
        auto packet = MakePacket(PacketType::Data, 2, 1);
        packet->SetSeqNumber(ToWire(FirstPacketNumber + number));
        packets.push_back(std::move(packet));
    }
    EXPECT_TRUE(connection.OnRecvPackets(std::move(packets)).empty()) << "taken";
    connection.Run();

    const auto answers = GetSendPackets(connection);
    ASSERT_EQ(answers.size(), 1U);
    const auto& sack = (*answers.begin()).GetPacket();
    EXPECT_EQ(sack->GetPacketType(), PacketType::Sack);
    EXPECT_EQ(sack->GetAckNumber(), ToWire(FirstPacketNumber + Count - 1));
    EXPECT_LE(sack->GetAcks().size(), 1U) << "the last one may be told twice";

    const std::stop_source stop;
    EXPECT_EQ(connection.Recv(stop.get_token(), IPacket::List()).size(), Count);
}

// The packets of several connections come mixed, with some that are for none.
TEST(ConnectionStateTest, MixedPacketsFindTheirConnections)
{
    FastTransportContext context(ConnectionAddr("127.0.0.1", 26300), FastTransport::Test::PayloadSize());
    const ConnectionAddr peer("127.0.0.1", 26310);
    const std::stop_source stop;
    const auto accept = [&](ConnectionID source) {
        auto syn = MakePacket(PacketType::Syn, source, 0);
        syn->SetAddr(peer);
        IPacket::List packets;
        packets.push_back(std::move(syn));
        EXPECT_EQ(context.OnReceive(std::move(packets)).size(), 1U);
        return std::dynamic_pointer_cast<Connection>(context.Accept(stop.get_token()));
    };
    const auto first = accept(7);
    const auto second = accept(8);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(second, nullptr);
    const ConnectionID one = first->GetConnectionKey().GetID();
    const ConnectionID two = second->GetConnectionKey().GetID();
    constexpr ConnectionID None = 999;

    // Of an earlier session, so that the connection only counts them.
    IPacket::List packets;
    for (const ConnectionID destination : { one, one, two, None, one, two, two, one }) {
        auto packet = MakePacket(PacketType::Data, 99, destination);
        packet->SetAddr(peer);
        packets.push_back(std::move(packet));
    }
    // The right number, but from elsewhere.
    auto stranger = MakePacket(PacketType::Data, 99, one);
    stranger->SetAddr(ConnectionAddr("127.0.0.1", 26320));
    packets.push_back(std::move(stranger));

    EXPECT_EQ(context.OnReceive(std::move(packets)).size(), 9U);
    EXPECT_EQ(first->GetStatistics().GetDroppedPackets(), 4U);
    EXPECT_EQ(second->GetStatistics().GetDroppedPackets(), 3U);
}

// The SYN-ACK got lost: the next packet of the other side tells the same.
// It used to end the process.
TEST(ConnectionStateTest, KeepAliveReplacesALostSynAck)
{
    NullConnectionEvents events;
    Connection connection(ConnectionState::WaitingSynAckState, ConnectionAddr(), 1, events);
    (void)connection.OnRecvPackets(MakePacket(PacketType::Sack, 2, 1));
    EXPECT_TRUE(connection.IsConnected());
    EXPECT_EQ(connection.GetDestinationID(), 2);
}

// Only a Sack acknowledges. The 0 in a data packet would mean 2^32 here, so it would
// free packets that have not arrived.
TEST(ConnectionStateTest, DataDoesNotAcknowledge)
{
    constexpr PacketNumber First = (PacketNumber { 1 } << 32U) - 10;
    NullConnectionEvents events;
    Connection connection(ConnectionState::DataState, ConnectionAddr(), 1, events, First, FastTransport::Protocol::RecvQueue::DefaultSlots);
    connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    connection.SetDestinationID(2);
    connection.Send(FastTransport::Test::CreateBuffers(3));
    connection.Run();
    auto packets = GetSendPackets(connection);
    ASSERT_EQ(packets.size(), 3U);
    for (auto& packet : packets) {
        packet.SetSendTime(std::chrono::steady_clock::now());
    }
    connection.ProcessSentPackets(std::move(packets));

    auto data = MakePacket(PacketType::Data, 2, 1);
    data->SetSeqNumber(ToWire(First));
    data->SetAckNumber(0);
    EXPECT_TRUE(connection.OnRecvPackets(std::move(data)).empty()) << "taken";
    connection.Run();
    EXPECT_TRUE(connection.TryGetFreeSendPackets().empty());

    auto sack = MakePacket(PacketType::Sack, 2, 1);
    sack->SetSeqNumber(ToWire(First + InitialWindow));
    sack->SetAckNumber(ToWire(First + 2));
    (void)connection.OnRecvPackets(std::move(sack));
    connection.Run();
    EXPECT_EQ(connection.TryGetFreeSendPackets().size(), 3U);
}

// The answer to a repeated SYN is another SYN-ACK.
TEST(ConnectionStateTest, RepeatedSynIsAnsweredAgain)
{
    NullConnectionEvents events;
    const auto connection = ListenState::Listen(ToIncomingSyn(*MakePacket(PacketType::Syn, 7, 0)), 1, events, nullptr, FastTransport::Protocol::RecvQueue::DefaultSlots);
    connection->SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(10)));
    for (int i = 0; i < 2; ++i) {
        connection->Run();
        auto packets = connection->GetPacketsToSend();
        ASSERT_EQ(packets.size(), 1U);
        EXPECT_EQ(packets.front().GetPacket()->GetPacketType(), PacketType::SynAck);
        EXPECT_EQ(connection->OnRecvPackets(MakePacket(PacketType::Syn, 7, 0)).size(), 1U);
    }
}

// Regression: each SYN from outside made a connection that was never removed,
// with a receive queue of 512 KB.
TEST(ConnectionStateTest, SynsOfStrangersLeaveRoomForTheServer)
{
    constexpr int Syns = 10000;
    constexpr int Batch = 100;
    FastTransportContext client(ConnectionAddr("127.0.0.1", 26000), FastTransport::Test::PayloadSize());
    const ConnectionAddr stranger("127.0.0.1", 26200);
    for (int sent = 0; sent < Syns; sent += Batch) {
        IPacket::List packets;
        for (int i = 1; i <= Batch; ++i) {
            auto packet = MakePacket(PacketType::Syn, static_cast<ConnectionID>(sent + i), 0);
            packet->SetSeqNumber(1);
            packet->SetAddr(stranger);
            packets.push_back(std::move(packet));
        }
        EXPECT_EQ(client.OnReceive(std::move(packets)).size(), static_cast<std::size_t>(Batch));
        ASSERT_LE(client.GetConnectionCount(), IncomingSyns::MaxCount);
    }

    FastTransportContext server(ConnectionAddr("127.0.0.1", 26100), FastTransport::Test::PayloadSize());
    const auto connection = server.Connect(ConnectionAddr("127.0.0.1", 26000));
    // Accept does not wait: it takes what is there.
    const std::stop_source stopped;
    stopped.request_stop();
    std::vector<IConnection::Ptr> accepted;
    const auto end = std::chrono::steady_clock::now() + TestTimeout;
    while (!connection->IsConnected() && std::chrono::steady_clock::now() < end) {
        if (auto next = client.Accept(stopped.get_token())) {
            accepted.push_back(std::move(next));
        }
        std::this_thread::sleep_for(5ms);
    }
    EXPECT_TRUE(connection->IsConnected()) << accepted.size() << " accepted";
}

// Without data both sides still tell each other that they are there. The
// connection used to be closed after 300 s of silence.
TEST(ConnectionStateTest, IdleConnectionIsKeptAlive)
{
    FastTransportContext server(ConnectionAddr("127.0.0.1", 24700), FastTransport::Test::PayloadSize());
    FastTransportContext client(ConnectionAddr("127.0.0.1", 24800), FastTransport::Test::PayloadSize());
    const auto connection = client.Connect(ConnectionAddr("127.0.0.1", 24700));
    const std::stop_source stop;
    const auto accepted = server.Accept(stop.get_token());
    ASSERT_NE(accepted, nullptr);

    std::this_thread::sleep_for((2 * IConnection::KeepAliveInterval) + 500ms);
    EXPECT_LT(connection->GetSilence(), IConnection::KeepAliveInterval + 500ms);
    EXPECT_LT(accepted->GetSilence(), IConnection::KeepAliveInterval + 500ms);
}

// A datagram from someone else used to end the process.
TEST(ConnectionStateTest, StrayPacketsAreIgnored)
{
    FastTransportContext server(ConnectionAddr("127.0.0.1", 24900), FastTransport::Test::PayloadSize());
    const int file = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0); // NOLINT(bugprone-signed-bitwise)
    ASSERT_GE(file, 0);
    sockaddr_in address {};
    address.sin_family = AF_INET;
    address.sin_port = htons(24900);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    const std::string garbage(100, 'x');
    for (const std::size_t size : { std::size_t { 0 }, std::size_t { 3 }, garbage.size() }) {
        EXPECT_EQ(sendto(file, garbage.data(), size, 0, reinterpret_cast<const sockaddr*>(&address), sizeof(address)), static_cast<ssize_t>(size)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }
    close(file);

    FastTransportContext client(ConnectionAddr("127.0.0.1", 25000), FastTransport::Test::PayloadSize());
    const auto connection = client.Connect(ConnectionAddr("127.0.0.1", 24900));
    std::stop_source stop;
    const std::jthread watchdog([&stop](const std::stop_token& done) {
        for (int i = 0; i < 100 && !done.stop_requested(); ++i) {
            std::this_thread::sleep_for(100ms);
        }
        stop.request_stop();
    });
    EXPECT_NE(server.Accept(stop.get_token()), nullptr);
}

namespace {
    constexpr std::size_t RestartPackets = 3000;

    // Everything the connection had is free again.
    std::size_t CountFreeSendPackets(IConnection& connection, std::size_t expected)
    {
        IPacket::List packets;
        const auto end = std::chrono::steady_clock::now() + TestTimeout;
        while (packets.size() < expected && std::chrono::steady_clock::now() < end) {
            packets.splice(connection.TryGetFreeSendPackets());
            std::this_thread::sleep_for(10ms);
        }
        const std::size_t count = packets.size();
        connection.AddFreeSendPackets(std::move(packets));
        return count;
    }

    bool WaitUntilLost(const IConnection& connection)
    {
        const auto end = std::chrono::steady_clock::now() + TestTimeout;
        while (!connection.IsLost() && std::chrono::steady_clock::now() < end) {
            std::this_thread::sleep_for(10ms);
        }
        return connection.IsLost();
    }

    // Sends `count` numbered packets and checks that they arrive in order.
    void SendNumbered(IConnection& from, IConnection& destination, std::uint32_t count)
    {
        std::stop_source stop;
        const std::jthread watchdog([&stop](const std::stop_token& done) {
            const auto end = std::chrono::steady_clock::now() + TestTimeout;
            while (!done.stop_requested() && std::chrono::steady_clock::now() < end) {
                std::this_thread::sleep_for(10ms);
            }
            stop.request_stop();
        });
        IPacket::List packets = from.TryGetFreeSendPackets();
        while (packets.size() < count && !stop.stop_requested()) {
            packets.splice(from.Send2(stop.get_token(), IPacket::List()));
        }
        std::uint32_t number = 0;
        IPacket::List message = packets.TryGenerate(count);
        for (auto& packet : message) {
            std::memcpy(packet->GetPayload().data(), &number, sizeof(number));
            ++number;
        }
        from.AddFreeSendPackets(std::move(packets));
        from.Send(std::move(message));

        std::uint32_t received = 0;
        while (received < count && !stop.stop_requested()) {
            IPacket::List data = destination.Recv(stop.get_token(), IPacket::List());
            for (auto& packet : data) {
                std::memcpy(&number, packet->GetPayload().data(), sizeof(number));
                ASSERT_EQ(number, received);
                ++received;
            }
            destination.AddFreeRecvPackets(std::move(data));
        }
        EXPECT_EQ(received, count);
    }
} // namespace

// The side that connects was killed and started again: the other side goes on
// with the same connection object and all its packets, in a new session.
TEST(ConnectionStateTest, ConnectingSideStartsAnew)
{
    FastTransportContext client(ConnectionAddr("127.0.0.1", 25200), FastTransport::Test::PayloadSize());
    auto server = std::make_unique<FastTransportContext>(ConnectionAddr("127.0.0.1", 25100), FastTransport::Test::PayloadSize());
    auto serverSide = server->Connect(ConnectionAddr("127.0.0.1", 25200));
    const std::stop_source stop;
    const auto clientSide = client.Accept(stop.get_token());
    clientSide->ExpectRestart();
    clientSide->AddFreeSendPackets(FastTransport::Test::CreateBuffers(RestartPackets));
    clientSide->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(RestartPackets));
    serverSide->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(RestartPackets));
    SendNumbered(*clientSide, *serverSide, 100);

    for (std::uint32_t session = 1; session <= 2; ++session) {
        serverSide.reset();
        server.reset();
        // Nobody will ever get these.
        IPacket::List lost = clientSide->TryGetFreeSendPackets();
        clientSide->Send(lost.TryGenerate(500));
        clientSide->AddFreeSendPackets(std::move(lost));

        server = std::make_unique<FastTransportContext>(ConnectionAddr("127.0.0.1", 25100), FastTransport::Test::PayloadSize());
        serverSide = server->Connect(ConnectionAddr("127.0.0.1", 25200));
        serverSide->AddFreeSendPackets(FastTransport::Test::CreateBuffers(RestartPackets));
        serverSide->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(RestartPackets));
        ASSERT_TRUE(WaitUntilLost(*clientSide));
        EXPECT_TRUE(clientSide->Recv(stop.get_token(), IPacket::List()).empty()) << "does not wait";
        ASSERT_TRUE(clientSide->Restart(stop.get_token()));
        EXPECT_EQ(clientSide->GetSession(), session);

        // A message made for the lost session.
        IPacket::List late = clientSide->Send2(stop.get_token(), IPacket::List());
        clientSide->SendInSession(session - 1, std::move(late));
        SendNumbered(*clientSide, *serverSide, 1000);
        // More than the credit at once.
        SendNumbered(*serverSide, *clientSide, 2000);
        SendNumbered(*serverSide, *clientSide, 2000);
        EXPECT_EQ(CountFreeSendPackets(*clientSide, RestartPackets), RestartPackets);
    }
}

// The side that accepts was started again: it answers that it does not know
// the connection, and the other side connects anew.
TEST(ConnectionStateTest, AcceptingSideStartsAnew)
{
    auto client = std::make_unique<FastTransportContext>(ConnectionAddr("127.0.0.1", 25400), FastTransport::Test::PayloadSize());
    FastTransportContext server(ConnectionAddr("127.0.0.1", 25300), FastTransport::Test::PayloadSize());
    const auto serverSide = server.Connect(ConnectionAddr("127.0.0.1", 25400));
    serverSide->ExpectRestart();
    serverSide->AddFreeSendPackets(FastTransport::Test::CreateBuffers(RestartPackets));
    const std::stop_source stop;
    auto clientSide = client->Accept(stop.get_token());
    clientSide->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(RestartPackets));
    SendNumbered(*serverSide, *clientSide, 100);

    clientSide.reset();
    client.reset();
    client = std::make_unique<FastTransportContext>(ConnectionAddr("127.0.0.1", 25400), FastTransport::Test::PayloadSize());
    ASSERT_TRUE(WaitUntilLost(*serverSide)) << "a keep-alive is enough to notice";
    ASSERT_TRUE(serverSide->Restart(stop.get_token()));
    clientSide = client->Accept(stop.get_token());
    clientSide->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(RestartPackets));
    SendNumbered(*serverSide, *clientSide, 1000);
    EXPECT_EQ(CountFreeSendPackets(*serverSide, RestartPackets), RestartPackets);
}

namespace {
    // One of them; true: the one that connects.
    class AbandonedSessionTest : public testing::TestWithParam<bool> { };
} // namespace

// Both programs go on. It was closed for ever.
TEST_P(AbandonedSessionTest, BothSidesBeginANewOne)
{
    FastTransportContext client(ConnectionAddr("127.0.0.1", 25800), FastTransport::Test::PayloadSize());
    FastTransportContext server(ConnectionAddr("127.0.0.1", 25700), FastTransport::Test::PayloadSize());
    const auto serverSide = server.Connect(ConnectionAddr("127.0.0.1", 25800));
    const std::stop_source stop;
    const auto clientSide = client.Accept(stop.get_token());
    for (const auto& side : { serverSide, clientSide }) {
        side->ExpectRestart();
        side->AddFreeSendPackets(FastTransport::Test::CreateBuffers(RestartPackets));
        side->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(RestartPackets));
    }
    for (std::uint32_t session = 1; session <= 3; ++session) {
        SendNumbered(*serverSide, *clientSide, 100);
        SendNumbered(*clientSide, *serverSide, 100);
        // On their way in both directions, or not taken by the application: they must not
        // come in the next session.
        for (const auto& side : { serverSide, clientSide }) {
            IPacket::List late = side->TryGetFreeSendPackets();
            side->Send(late.TryGenerate(500));
            side->AddFreeSendPackets(std::move(late));
        }
        const auto& abandoned = GetParam() ? serverSide : clientSide;
        const auto& other = GetParam() ? clientSide : serverSide;
        abandoned->Abandon();
        EXPECT_TRUE(abandoned->IsLost());
        // The other one learns of it at the latest from the SYN, and that is sent by Restart.
        std::jthread restart([&] { EXPECT_TRUE(abandoned->Restart(stop.get_token())); });
        ASSERT_TRUE(WaitUntilLost(*other));
        ASSERT_TRUE(other->Restart(stop.get_token()));
        restart.join();
        EXPECT_EQ(serverSide->GetSession(), session);
        EXPECT_EQ(clientSide->GetSession(), session);
    }
    SendNumbered(*serverSide, *clientSide, 2000);
    SendNumbered(*clientSide, *serverSide, 2000);
    EXPECT_EQ(CountFreeSendPackets(*serverSide, RestartPackets), RestartPackets);
    EXPECT_EQ(CountFreeSendPackets(*clientSide, RestartPackets), RestartPackets);
}

INSTANTIATE_TEST_SUITE_P(ConnectionStateTest, AbandonedSessionTest, testing::Bool());

// The application calls Abandon in a thread of its own. The send thread took the queues away
// while the receiver still used them.
TEST(ConnectionStateTest, OnlyTheReceiverEndsAnAbandonedSession)
{
    class Receiver final : public ConnectionEvents {
    public:
        void OnSendPacket() override { }
        void RunAsReceiver(const std::function<void()>& work) override { _work = work; }
        void FinishBatch() const { _work(); }

    private:
        std::function<void()> _work;
    };
    Receiver receiver;
    Connection connection(ConnectionState::WaitingSynAckState, ConnectionAddr(), 1, receiver);
    connection.ExpectRestart();
    connection.Abandon();
    EXPECT_FALSE(connection.IsLost()) << "the receiver is at work";
    receiver.FinishBatch();
    EXPECT_TRUE(connection.IsLost());
}

// An acknowledgement may let this side send more, so only data may wait for its own.
TEST(ConnectionStateTest, OnlyTheAcknowledgementOfDataMayWait)
{
    class Counter final : public ConnectionEvents {
    public:
        void OnSendPacket() override { ++_packets; }
        void OnSendAck() override { ++_acks; }
        [[nodiscard]] int GetPackets() const { return _packets; }
        [[nodiscard]] int GetAcks() const { return _acks; }

    private:
        int _packets = 0;
        int _acks = 0;
    };
    Counter events;
    Connection connection(ConnectionState::DataState, ConnectionAddr(), 1, events);
    const auto receive = [&connection](const std::vector<PacketType>& types) {
        auto packets = FastTransport::Test::CreateBuffers(types.size());
        auto type = types.begin();
        for (auto& packet : packets) {
            packet->SetPacketType(*type++);
        }
        (void)connection.OnRecvPackets(std::move(packets));
    };

    receive({ PacketType::Data, PacketType::Data });
    EXPECT_EQ(events.GetAcks(), 1);
    EXPECT_EQ(events.GetPackets(), 0);

    receive({ PacketType::Data, PacketType::Sack, PacketType::Data });
    EXPECT_EQ(events.GetAcks(), 1);
    EXPECT_EQ(events.GetPackets(), 1);
}

TEST(ConnectionStateTest, AbandonClosesAConnectionThatDoesNotExpectARestart)
{
    NullConnectionEvents events;
    Connection connection(ConnectionState::WaitingSynAckState, ConnectionAddr(), 1, events);
    connection.Abandon();
    EXPECT_TRUE(connection.IsClosed());
}

namespace {
    // Starts the loopback interface in the network of this thread, the kernel
    // gives it 127.0.0.1. Returns errno, 0 if it worked.
    int StartLoopback()
    {
        // NOLINTBEGIN: ioctl has no other interface than unions and varargs
        const int file = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        if (file < 0) {
            return errno;
        }
        ifreq request {};
        std::memcpy(request.ifr_name, "lo", sizeof("lo"));
        int error = ioctl(file, SIOCGIFFLAGS, &request) == 0 ? 0 : errno;
        if (error == 0) {
            const auto flags = static_cast<unsigned>(request.ifr_flags);
            constexpr auto Up = static_cast<unsigned>(IFF_UP);
            request.ifr_flags = static_cast<short>(flags | Up);
            error = ioctl(file, SIOCSIFFLAGS, &request) == 0 ? 0 : errno;
        }
        close(file);
        return error;
        // NOLINTEND
    }

    // Gives the loopback interface 127.0.0.1 or takes it away, and the route
    // with it. Switching the interface off is not enough: the route to its
    // address stays, and the kernel drops the packets without an error.
    // Returns errno, 0 if it worked.
    int SetLoopbackAddress(bool isPresent)
    {
        // NOLINTBEGIN: ioctl has no other interface than unions and varargs
        const int file = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        if (file < 0) {
            return errno;
        }
        sockaddr_in address {};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(isPresent ? INADDR_LOOPBACK : INADDR_ANY); // 0.0.0.0 removes it
        ifreq request {};
        std::memcpy(request.ifr_name, "lo", sizeof("lo"));
        std::memcpy(&request.ifr_addr, &address, sizeof(address));
        const int error = ioctl(file, SIOCSIFADDR, &request) == 0 ? 0 : errno;
        close(file);
        return error;
        // NOLINTEND
    }

    bool CanSend()
    {
        const int file = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0); // NOLINT(bugprone-signed-bitwise)
        if (file < 0) {
            ADD_FAILURE() << "no socket, this says nothing about the network";
            return false;
        }
        sockaddr_in address {};
        address.sin_family = AF_INET;
        address.sin_port = htons(9);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        const bool sent = sendto(file, "x", 1, 0, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 1; // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        close(file);
        return sent;
    }

    void SendDuringAnOutage()
    {
        static constexpr auto Outage = 1s;
        FastTransportContext client(ConnectionAddr("0.0.0.0", 25600), FastTransport::Test::PayloadSize());
        FastTransportContext server(ConnectionAddr("0.0.0.0", 25500), FastTransport::Test::PayloadSize());
        const auto serverSide = server.Connect(ConnectionAddr("127.0.0.1", 25600));
        const std::stop_source stop;
        const auto clientSide = client.Accept(stop.get_token());
        serverSide->AddFreeSendPackets(FastTransport::Test::CreateBuffers(RestartPackets));
        clientSide->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(RestartPackets));
        SendNumbered(*serverSide, *clientSide, 100);
        ASSERT_TRUE(CanSend());

        const auto begin = std::chrono::steady_clock::now();
        ASSERT_EQ(SetLoopbackAddress(false), 0);
        ASSERT_FALSE(CanSend());
        // Started here, so it is in the same network.
        const std::jthread repair([] {
            std::this_thread::sleep_for(Outage);
            EXPECT_EQ(SetLoopbackAddress(true), 0);
        });
        SendNumbered(*serverSide, *clientSide, 1000);
        EXPECT_GE(std::chrono::steady_clock::now() - begin, Outage);
        EXPECT_EQ(CountFreeSendPackets(*serverSide, RestartPackets), RestartPackets);
    }
} // namespace

// A failed sendmmsg used to end the process. Now the packets count as lost,
// and arrive when the network is back.
TEST(ConnectionStateTest, NetworkGoneForAWhile)
{
    int error = 0;
    // A thread of its own: it gets a network of its own, and so do the threads
    // it starts. The other tests keep theirs.
    std::jthread([&error] {
        error = unshare(CLONE_NEWNET) == 0 ? StartLoopback() : errno;
        if (error == 0) {
            SendDuringAnOutage();
        }
    }).join();
    if (error == EPERM) {
        GTEST_SKIP() << "needs the right to make a network namespace";
    }
    EXPECT_EQ(error, 0);
}

// Without ExpectRestart nobody would begin the next session.
TEST(ConnectionStateTest, ResetClosesAConnectionThatDoesNotExpectIt)
{
    NullConnectionEvents events;
    Connection connection(ConnectionState::WaitingSynAckState, ConnectionAddr(), 1, events);
    (void)connection.OnRecvPackets(MakePacket(PacketType::SynAck, 2, 1));
    connection.OnReset(3);
    EXPECT_FALSE(connection.IsClosed()) << "about another connection";
    connection.OnReset(2);
    EXPECT_TRUE(connection.IsClosed());
}

} // namespace FastTransport::Protocol
