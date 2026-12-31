#include "SealedConnection.hpp"
#include "FakeConnection.hpp"
#include "TestConnection.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <future>
#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "Hkdf.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

namespace {
    using Side = SealedConnection::Side;
    using SealOn = SealedConnection::SealOn;
    constexpr std::size_t Packets = 300;
    constexpr std::string_view Text = "nobody else may read this";

    // Keeps what is sent, and returns what a test gives it.
    class Wire final : public FastTransport::Test::FakeConnection {
        using IPacket = Protocol::IPacket;

    public:
        [[nodiscard]] std::optional<Secret> TakeSecret() override { return Secret { std::byte { 7 } }; }
        [[nodiscard]] bool IsLost() const override { return false; }
        [[nodiscard]] bool Restart(std::stop_token /*stop*/) override { return true; }
        void SendInSession(std::uint32_t /*session*/, IPacket::List&& data) override { _sent.push_back(std::move(data)); }
        [[nodiscard]] IPacket::List Recv(std::stop_token stop, IPacket::List&& freePackets) override
        {
            if (_received.empty()) {
                return FakeConnection::Recv(std::move(stop), std::move(freePackets));
            }
            auto received = std::move(_received.front());
            _received.pop_front();
            return received;
        }

        [[nodiscard]] std::vector<IPacket::List>& GetSent() { return _sent; }
        // Together with what was given before and is not taken yet.
        void Receive(const std::vector<std::vector<std::byte>>& payloads)
        {
            if (_received.empty()) {
                _received.emplace_back();
            }
            _received.back().splice(MakePackets(payloads));
        }
        // On its own, after the rest.
        void ReceiveNext(IPacket::List&& packets) { _received.push_back(std::move(packets)); }
        [[nodiscard]] static IPacket::List MakePackets(std::span<const std::vector<std::byte>> payloads)
        {
            auto packets = FastTransport::Test::CreateBuffers(payloads.size());
            auto payload = payloads.begin();
            for (auto& packet : packets) {
                packet->SetPayload(*payload++);
            }
            return packets;
        }

    private:
        std::vector<IPacket::List> _sent;
        std::deque<IPacket::List> _received;
    };

    std::vector<std::vector<std::byte>> Copy(const IPacket::List& message)
    {
        std::vector<std::vector<std::byte>> payloads;
        for (const auto& packet : message) {
            const auto payload = packet->GetPayload();
            payloads.emplace_back(payload.begin(), payload.end());
        }
        return payloads;
    }

    // Two sides that share a secret, with a test between them.
    struct Pair {
        // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
        std::shared_ptr<Wire> fromServer = std::make_shared<Wire>();
        std::shared_ptr<Wire> toClient = std::make_shared<Wire>();
        SealedConnection server;
        SealedConnection client;
        // NOLINTEND(misc-non-private-member-variables-in-classes)

        Pair()
            : Pair(Compression::Always)
        {
        }

        explicit Pair(Compression compression)
            : server(fromServer, Side::Connecting, SealOn::Sender, compression)
            , client(toClient, Side::Accepting, SealOn::Workers, compression)
        {
            fromServer->AddFreeSendPackets(FastTransport::Test::CreateBuffers(Packets));
            server.AddFreeSendPackets(FastTransport::Test::CreateBuffers(Packets));
            client.AddFreeRecvPackets(FastTransport::Test::CreateBuffers(Packets));
            const std::stop_source stop;
            EXPECT_TRUE(server.Begin(stop.get_token()));
            EXPECT_TRUE(client.Begin(stop.get_token()));
        }

        // What goes over the wire for a message.
        std::vector<std::vector<std::byte>> Send(std::uint64_t messageId)
        {
            MessageWriter writer(server.TryGetFreeSendPackets());
            writer.SetId(messageId);
            writer << std::string(Text);
            server.Send(writer.GetWritedPackets());
            server.AddFreeSendPackets(writer.GetPackets());
            return Copy(fromServer->GetSent().back());
        }

        IPacket::List Recv() { return client.Recv({}, {}); }
    } __attribute__((aligned(128)));

    // Fields, and data in packets of its own, as the answer to a read.
    IPacket::List WriteMessage(IConnection& connection, const std::stop_token& stop, std::uint64_t messageId, std::size_t dataPackets)
    {
        IPacket::List free;
        while (free.size() < dataPackets + 10 && !stop.stop_requested()) {
            free.splice(connection.GetFreeSendPackets(stop));
        }
        MessageWriter writer(std::move(free));
        writer.SetId(messageId);
        writer << std::string(Text);
        auto data = writer.GetDataPackets(dataPackets);
        for (auto& packet : data) {
            std::ranges::fill(packet->GetPayload(), static_cast<std::byte>(messageId));
        }
        data.back()->SetPayloadSize(77);
        writer << std::move(data);
        auto message = writer.GetWritedPackets();
        connection.AddFreeSendPackets(writer.GetPackets());
        return message;
    }

    void ExpectMessage(IConnection& connection, IPacket::List&& message, std::uint64_t messageId, std::size_t dataPackets)
    {
        ASSERT_FALSE(message.empty());
        MessageReader reader(std::move(message));
        EXPECT_EQ(reader.GetId(), messageId);
        std::string text;
        IPacket::List data;
        reader >> text >> data;
        ASSERT_EQ(data.size(), dataPackets);
        EXPECT_EQ(data.back()->GetPayload().size(), 77U);
        for (const auto& packet : data) {
            EXPECT_TRUE(std::ranges::all_of(packet->GetPayload(), [&](std::byte value) { return value == static_cast<std::byte>(messageId); }));
        }
        EXPECT_FALSE(reader.IsBad());
        EXPECT_EQ(text, Text);
        connection.AddFreeRecvPackets(reader.GetPackets());
        connection.AddFreeRecvPackets(std::move(data));
    }
} // namespace

TEST(SealedConnectionTest, OnlyTheOtherSideCanReadAMessage)
{
    Pair pair;
    const auto sent = pair.Send(5);
    for (const auto& payload : sent) {
        EXPECT_TRUE(std::ranges::search(payload, std::as_bytes(std::span(Text))).empty());
    }
    EXPECT_EQ(pair.server.GetSendPool()->CountFree(), Packets) << "they are free once the message is sealed";

    pair.toClient->Receive(sent);
    MessageReader reader(pair.Recv());
    std::string text;
    reader >> text;
    EXPECT_EQ(reader.GetId(), 5U);
    EXPECT_FALSE(reader.IsHurried());
    EXPECT_EQ(text, Text);
    EXPECT_TRUE(pair.toClient->WaitForReturned(sent.size()));
}

// SendQueue marks a message that is sealed already.
TEST(SealedConnectionTest, AHurriedMessageSaysSo)
{
    Pair pair;
    (void)pair.Send(5);
    auto& message = pair.fromServer->GetSent().back();
    MessageWriter::WriteId(*message.front(), MessageWriter::ReadId(*message.front()) | MessageWriter::HurriedBit);
    pair.toClient->Receive(Copy(message));
    const MessageReader reader(pair.Recv());
    EXPECT_EQ(reader.GetId(), 5U);
    EXPECT_TRUE(reader.IsHurried());
}

TEST(SealedConnectionTest, AWrongMessageEndsTheConnection)
{
    using Payloads = std::vector<std::vector<std::byte>>;
    const auto refuses = [](const auto& change) {
        Pair pair;
        Payloads sent = pair.Send(5);
        change(sent);
        pair.toClient->Receive(sent);
        while (!pair.Recv().empty()) { }
        // Every packet is back.
        return pair.client.IsClosed() && pair.toClient->WaitForReturned(sent.size());
    };
    EXPECT_FALSE(refuses([](Payloads& /*sent*/) { }));
    EXPECT_TRUE(refuses([](Payloads& sent) { sent.front().back() ^= std::byte { 1 }; })) << "changed data";
    EXPECT_TRUE(refuses([](Payloads& sent) { sent.front()[4] ^= std::byte { 1 }; })) << "another ID";
    EXPECT_TRUE(refuses([](Payloads& sent) { sent.front()[0] = std::byte { 0 }; })) << "no packets";
    EXPECT_TRUE(refuses([](Payloads& sent) { sent.front()[3] = std::byte { 0xff }; })) << "too many packets";
    EXPECT_TRUE(refuses([](Payloads& sent) { sent.front().resize(5); })) << "cut";
    EXPECT_TRUE(refuses([](Payloads& sent) { sent.front().pop_back(); })) << "cut";
    EXPECT_TRUE(refuses([](Payloads& sent) { sent.push_back(sent.front()); })) << "it comes again";
}

// Several threads open them.
TEST(SealedConnectionTest, MessagesThatCameTogetherKeepTheirOrder)
{
    constexpr std::uint64_t Messages = 100;
    Pair pair;
    std::size_t packets = 0;
    for (std::uint64_t id = 1; id <= Messages; ++id) {
        const auto sent = pair.Send(id);
        packets += sent.size();
        pair.toClient->Receive(sent);
        pair.fromServer->AddFreeSendPackets(std::exchange(pair.fromServer->GetSent().back(), {}));
    }
    for (std::uint64_t id = 1; id <= Messages; ++id) {
        auto message = pair.Recv();
        ASSERT_FALSE(message.empty());
        MessageReader reader(std::move(message));
        std::string text;
        reader >> text;
        EXPECT_EQ(reader.GetId(), id);
        EXPECT_EQ(text, Text);
        pair.client.AddFreeRecvPackets(reader.GetPackets());
    }
    EXPECT_TRUE(pair.toClient->WaitForReturned(packets));
}

TEST(SealedConnectionTest, AMessageAheadOfItsTurnDoesNotCutAnother)
{
    constexpr std::size_t DataPackets = 5;
    Pair pair(Compression::Never); // so that they stay long
    const auto pass = [&](std::uint64_t messageId) {
        const std::stop_source stop;
        pair.server.Send(WriteMessage(pair.server, stop.get_token(), messageId, DataPackets));
        return Copy(pair.fromServer->GetSent().back());
    };
    const auto first = pass(1);
    const auto second = pass(MessageWriter::AnyOrderBit | 2U);
    ASSERT_GT(first.size(), 2U);

    // A packet of the first is lost, so the rest of it comes after the second.
    pair.toClient->ReceiveNext(Wire::MakePackets(std::span(first).first(1)));
    auto packets = Wire::MakePackets(second);
    std::uint32_t place = 0;
    for (auto& packet : packets) {
        packet->SetMessagePlace(++place);
    }
    packets.splice(Wire::MakePackets(std::span(first).subspan(1)));
    pair.toClient->ReceiveNext(std::move(packets));

    ExpectMessage(pair.client, pair.Recv(), 2, DataPackets);
    ExpectMessage(pair.client, pair.Recv(), 1, DataPackets);
    EXPECT_TRUE(pair.toClient->WaitForReturned(first.size() + second.size()));
}

TEST(SealedConnectionTest, WhatCameBeforeARestartIsNotDelivered)
{
    Pair pair;
    std::size_t packets = 0;
    const auto pass = [&](std::uint64_t messageId) {
        const auto sent = pair.Send(messageId);
        packets += sent.size();
        pair.toClient->Receive(sent);
    };
    for (std::uint64_t id = 1; id <= 5; ++id) {
        pass(id);
    }
    EXPECT_EQ(MessageReader(pair.Recv()).GetId(), 1U);
    const std::stop_source stop;
    ASSERT_TRUE(pair.client.Restart(stop.get_token()));
    ASSERT_TRUE(pair.server.Restart(stop.get_token()));
    EXPECT_TRUE(pair.toClient->WaitForReturned(packets)) << "those of the old session are back";
    pass(6);
    auto message = pair.Recv();
    ASSERT_FALSE(message.empty());
    EXPECT_EQ(MessageReader(std::move(message)).GetId(), 6U);
}

// The other side does not answer, and the program ends.
TEST(SealedConnectionTest, ASendThatWaitsGivesUp)
{
    Pair pair;
    while (pair.fromServer->GetSendPool()->CountFree() != 0) {
        (void)pair.Send(1);
    }
    MessageWriter writer(pair.server.TryGetFreeSendPackets());
    writer << 1;
    const auto sending = std::async(std::launch::async, [&, message = writer.GetWritedPackets()] mutable { pair.server.Send(std::move(message)); });
    EXPECT_EQ(sending.wait_for(200ms), std::future_status::timeout);
    pair.server.StopSending();
    ASSERT_EQ(sending.wait_for(10s), std::future_status::ready);
    pair.server.AddFreeSendPackets(writer.GetPackets());
    EXPECT_EQ(pair.server.GetSendPool()->CountFree(), Packets) << "those of the message are back";
}

// Both programs go on. The connection was closed for ever.
TEST(SealedConnectionTest, AForgedMessageOnlyEndsTheSession)
{
    const ConnectionAddr clientAddress("127.0.0.1", 27220);
    const std::stop_source stop;
    FastTransportContext clientContext(clientAddress, FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    FastTransportContext serverContext(ConnectionAddr("127.0.0.1", 27230), FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    const auto belowServer = serverContext.Connect(clientAddress);
    const auto belowClient = clientContext.Accept(stop.get_token());
    SealedConnection server(belowServer, Side::Connecting, SealOn::Sender, Compression::Auto);
    SealedConnection client(belowClient, Side::Accepting, SealOn::Workers, Compression::Auto);
    for (IConnection* const connection : std::initializer_list<IConnection*> { belowServer.get(), belowClient.get(), &server, &client }) {
        connection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(Packets));
        connection->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(Packets));
    }
    ASSERT_TRUE(client.Begin(stop.get_token()));
    ASSERT_TRUE(server.Begin(stop.get_token()));

    const auto pass = [&](SealedConnection& from, SealedConnection& target, std::uint64_t messageId) {
        from.Send(WriteMessage(from, stop.get_token(), messageId, 40));
        ExpectMessage(target, target.Recv(stop.get_token(), {}), messageId, 40);
    };
    // Below the encryption: as if somebody had sent it in the name of `from`.
    const auto forge = [&](IConnection& from) {
        MessageWriter writer(from.GetFreeSendPackets(stop.get_token()));
        writer.SetId(3);
        writer << std::string(Text);
        from.Send(writer.GetWritedPackets());
        from.AddFreeSendPackets(writer.GetPackets());
    };
    const auto expectNewSession = [&](SealedConnection& refusing, SealedConnection& other) {
        EXPECT_TRUE(refusing.Recv(stop.get_token(), {}).empty());
        ASSERT_TRUE(refusing.IsLost());
        const std::jthread restart([&] { EXPECT_TRUE(refusing.Restart(stop.get_token())); });
        EXPECT_TRUE(other.Recv(stop.get_token(), {}).empty()) << "it learns of that";
        ASSERT_TRUE(other.IsLost());
        ASSERT_TRUE(other.Restart(stop.get_token()));
    };
    for (std::uint64_t round = 1; round <= 3; ++round) {
        pass(server, client, round);
        pass(client, server, round);
        forge(*belowServer);
        expectNewSession(client, server);
        pass(server, client, round);
        pass(client, server, round);
        forge(*belowClient);
        expectNewSession(server, client);
    }
    pass(server, client, 9);
    pass(client, server, 9);
    EXPECT_EQ(client.GetSendPool()->CountFree(), Packets);
    EXPECT_EQ(server.GetSendPool()->CountFree(), Packets);
}

// Over the network, more than all packets hold, with the other side started anew.
TEST(SealedConnectionTest, MessagesArriveInEachSession)
{
    constexpr std::size_t DataPackets = 40;
    constexpr std::uint64_t Messages = 50;
    const ConnectionAddr clientAddress("127.0.0.1", 27200);
    const auto give = [](IConnection& connection) {
        connection.AddFreeSendPackets(FastTransport::Test::CreateBuffers(Packets));
        connection.AddFreeRecvPackets(FastTransport::Test::CreateBuffers(Packets));
    };
    std::stop_source stop;
    FastTransportContext clientContext(clientAddress, FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
    std::unique_ptr<SealedConnection> client;
    for (std::uint32_t session = 0; session < 2; ++session) {
        FastTransportContext serverContext(ConnectionAddr("127.0.0.1", 27210), FastTransport::Test::PayloadSize(), FastTransport::Test::MakeKeys('a'));
        const auto below = serverContext.Connect(clientAddress);
        give(*below);
        SealedConnection server(below, Side::Connecting, SealOn::Sender, Compression::Auto);
        give(server);
        if (client == nullptr) {
            const auto accepted = clientContext.Accept(stop.get_token());
            give(*accepted);
            client = std::make_unique<SealedConnection>(accepted, Side::Accepting, SealOn::Workers, Compression::Auto);
            give(*client);
            ASSERT_TRUE(client->Begin(stop.get_token()));
        } else {
            while (!client->IsLost()) {
                std::this_thread::sleep_for(5ms);
            }
            EXPECT_TRUE(client->Recv(stop.get_token(), {}).empty());
            ASSERT_TRUE(client->Restart(stop.get_token()));
            // One that was made for the last session.
            client->SendInSession(session - 1, WriteMessage(*client, stop.get_token(), 99, 1));
            EXPECT_EQ(client->GetSendPool()->CountFree(), Packets);
        }
        EXPECT_EQ(client->GetSession(), session);
        ASSERT_TRUE(server.Begin(stop.get_token()));

        const auto exchange = [&](SealedConnection& from, SealedConnection& target) {
            const std::jthread sender([&] {
                for (std::uint64_t id = 1; id <= Messages; ++id) {
                    from.Send(WriteMessage(from, stop.get_token(), id, DataPackets));
                }
            });
            for (std::uint64_t id = 1; id <= Messages; ++id) {
                ExpectMessage(target, target.Recv(stop.get_token(), {}), id, DataPackets);
                if (testing::Test::HasFatalFailure()) {
                    // Nobody waits for the rest.
                    stop.request_stop();
                    return;
                }
            }
        };
        std::jthread there([&] { exchange(server, *client); });
        exchange(*client, server);
        there.join();
        ASSERT_FALSE(HasFatalFailure());
        EXPECT_EQ(client->GetSendPool()->CountFree(), Packets);
        EXPECT_EQ(server.GetSendPool()->CountFree(), Packets);
    }
}

} // namespace FastTransport::Protocol
