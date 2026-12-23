#include "IConnectionState.hpp"
#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <span>
#include <stop_token>
#include <thread>
#include <utility>

#include "Connection.hpp"
#include "ConnectionAddr.hpp"
#include "ConnectionEvents.hpp"
#include "HeaderTypes.hpp"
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
        states.emplace(ConnectionState::WaitingSynState, std::make_unique<WaitingSynState>());
        return states;
    }

    OutgoingPacket::List GetSendPackets(Connection& connection)
    {
        auto timeout = std::chrono::steady_clock::now() + TestTimeout;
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
    connection.SetInternalFreePackets(UDPQueue::CreateBuffers(10000), UDPQueue::CreateBuffers(10000));
    sourceState = states[sourceState]->SendPackets(connection);
    EXPECT_EQ(sourceState, ConnectionState::WaitingSynAckState);
    auto packets = GetSendPackets(connection);

    EXPECT_EQ(packets.size(), 1);
    EXPECT_EQ(packets.front().GetPacket()->GetPacketType(), PacketType::Syn);

    const ConnectionID destinationID = 1;
    auto [destinationConnection, freePackets] = ListenState::Listen(std::move(packets.front().GetPacket()), destinationID, events);
    EXPECT_EQ(destinationConnection != nullptr, true);
    destinationConnection->SetInternalFreePackets(UDPQueue::CreateBuffers(10000), UDPQueue::CreateBuffers(10000));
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
    connection.SetInternalFreePackets(UDPQueue::CreateBuffers(10000), UDPQueue::CreateBuffers(10000));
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
    auto [destinationConnection, freePackets] = ListenState::Listen(std::move(packets.front().GetPacket()), destinationID, events2);
    EXPECT_EQ(destinationConnection != nullptr, true);
    destinationConnection->SetInternalFreePackets(UDPQueue::CreateBuffers(10000), UDPQueue::CreateBuffers(10000));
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
        connection.SetInternalFreePackets(UDPQueue::CreateBuffers(10), UDPQueue::CreateBuffers(10));
        auto synAck = std::move(UDPQueue::CreateBuffers(1).front());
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

        connection.Send(UDPQueue::CreateBuffers(1));
        connection.Run();
        // Only DataState takes the user's data to send it.
        stuck += connection.GetSendUserData().empty() ? 0 : 1;
    }
    EXPECT_EQ(stuck, 0) << "of " << Attempts;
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
    connection.AddFreeSendPackets(UDPQueue::CreateBuffers(3));

    const bool woken = waiter.wait_for(TestTimeout) == std::future_status::ready;
    EXPECT_TRUE(woken) << "Send2 kept waiting after AddFreeSendPackets";
    if (!woken) {
        stop.request_stop();
    }
    EXPECT_EQ(waiter.get(), woken ? 3U : 0U);
}

} // namespace FastTransport::Protocol
