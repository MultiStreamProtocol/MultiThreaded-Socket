#include "PacketNumber.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <random>
#include <span>
#include <utility>
#include <vector>

#include "Connection.hpp"
#include "ConnectionAddr.hpp"
#include "ConnectionEvents.hpp"
#include "ConnectionState.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "IRecvQueue.hpp"
#include "IStatistics.hpp"
#include "LockedList.hpp"
#include "OutgoingPacket.hpp"
#include "RecvQueue.hpp"
#include "TestTime.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {

namespace {
    using Clock = std::chrono::steady_clock;

    constexpr PacketNumber FirstNumber = (PacketNumber { 1 } << 32U) - 3000;
    constexpr std::uint32_t PacketCount = 10000; // in each direction

    class NullConnectionEvents : public ConnectionEvents {
    public:
        void OnSendPacket() override { }
    };

    // One direction. Loses some packets and delays others, so that they are overtaken.
    class Link {
    public:
        explicit Link(std::uint32_t seed)
            : _random(seed)
        {
        }

        void Send(std::span<const std::byte> data, Clock::time_point now)
        {
            if (_random() % 100 < 3) {
                return;
            }
            const bool delayed = _random() % 100 < 10;
            const std::chrono::microseconds delay(delayed ? _random() % 20000 : 0);
            _datagrams.emplace(now + delay, std::vector<std::byte>(data.begin(), data.end()));
        }

        [[nodiscard]] std::vector<std::vector<std::byte>> Receive(Clock::time_point now)
        {
            std::vector<std::vector<std::byte>> due;
            while (!_datagrams.empty() && _datagrams.begin()->first <= now) {
                due.push_back(std::move(_datagrams.begin()->second));
                _datagrams.erase(_datagrams.begin());
            }
            return due;
        }

    private:
        std::mt19937 _random;
        std::multimap<Clock::time_point, std::vector<std::byte>> _datagrams;
    };

    // A connection with the work of the threads of FastTransportContext.
    class Side {
    public:
        Side(ConnectionEvents& events, ConnectionID own, ConnectionID other)
            : _connection(ConnectionState::DataState, ConnectionAddr(), own, events, FirstNumber, FastTransport::Protocol::RecvQueue::DefaultSlots)
        {
            _connection.SetDestinationID(other);
            _connection.SetServicePackets(std::make_shared<IPacket::List>(FastTransport::Test::CreateBuffers(100)));
            _connection.AddFreeRecvPackets(FastTransport::Test::CreateBuffers(2000));

            IPacket::List message = FastTransport::Test::CreateBuffers(PacketCount);
            std::uint32_t number = 0;
            for (auto& packet : message) {
                packet->SetPayload(std::as_bytes(std::span(&number, 1)));
                ++number;
            }
            _connection.Send(std::move(message));
        }

        void Send(Link& link)
        {
            _connection.Run();
            OutgoingPacket::List packets = _connection.GetPacketsToSend();
            const auto now = Clock::now();
            for (auto& packet : packets) {
                packet.SetSendTime(now);
                link.Send(FastTransport::Test::GetBytes(*packet.GetPacket()), now);
            }
            _connection.ProcessSentPackets(std::move(packets));
            _acknowledged += _connection.TryGetFreeSendPackets().size();
        }

        void Receive(Link& link)
        {
            for (const auto& data : link.Receive(Clock::now())) {
                ASSERT_FALSE(_freePackets.empty()) << "more than the window";
                IPacket::Ptr packet = std::move(_freePackets.back());
                _freePackets.pop_back();
                packet->SetDatagram(data);
                _freePackets.splice(_connection.OnRecvPackets(std::move(packet)));
            }
            _connection.ProcessRecvPackets();

            IPacket::List received;
            _connection.GetRecvQueue().GetUserData().LockedSwap(received);
            for (auto& packet : received) {
                std::uint32_t number = 0;
                ASSERT_EQ(packet->GetPayload().size(), sizeof(number));
                std::memcpy(&number, packet->GetPayload().data(), sizeof(number));
                ASSERT_EQ(number, _received);
                ++_received;
            }
            _connection.AddFreeRecvPackets(std::move(received));
        }

        [[nodiscard]] bool IsDone() const { return _received == PacketCount && _acknowledged == PacketCount; }
        [[nodiscard]] std::uint32_t GetReceived() const { return _received; }
        [[nodiscard]] std::size_t GetAcknowledged() const { return _acknowledged; }
        [[nodiscard]] std::uint64_t GetLost() const { return _connection.GetStatistics().GetLostPackets(); }
        [[nodiscard]] std::size_t GetLinkPackets() const { return _connection.GetLinkPackets(); }

    private:
        Connection _connection;
        // More than the window without the packets given to the connection.
        IPacket::List _freePackets = FastTransport::Test::CreateBuffers(2000);
        std::uint32_t _received = 0;
        std::size_t _acknowledged = 0;
    };
} // namespace

// The connection used to stop for good: the window, the numbers and the
// acknowledgements began again at 0, and everything counted as received before.
TEST(PacketNumberOverflowTest, DataGoesOnInBothDirections)
{
    NullConnectionEvents events;
    Side left(events, 1, 2);
    Side right(events, 2, 1);
    Link toRight(1);
    Link toLeft(2);

    const auto deadline = Clock::now() + FastTransport::Test::TimeLimit(std::chrono::seconds(30));
    while (!(left.IsDone() && right.IsDone()) && Clock::now() < deadline) {
        left.Send(toRight);
        right.Send(toLeft);
        left.Receive(toLeft);
        right.Receive(toRight);
        ASSERT_FALSE(HasFatalFailure());
    }

    for (const Side* side : { &left, &right }) {
        EXPECT_EQ(side->GetReceived(), PacketCount);
        EXPECT_EQ(side->GetAcknowledged(), PacketCount);
        EXPECT_GT(side->GetLost(), 0U);
        EXPECT_GT(side->GetLinkPackets(), 0U) << "the application is told what was measured";
    }
}

} // namespace FastTransport::Protocol
