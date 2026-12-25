#include "Socket.hpp"
#include <Tracy.hpp>
#include <gtest/gtest.h>

#include <chrono>
#include <compare>
#include <cstddef>
#include <functional>
#include <memory>
#include <set>
#include <thread>
#include <utility>
#include <vector>

#include "ConnectionAddr.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "Packet.hpp"

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

TEST(SocketTest, Socket)
{
    Socket src(ConnectionAddr("0.0.0.0", 13100));
    Socket dst(ConnectionAddr("0.0.0.0", 13200));

    src.Init();
    dst.Init();

    constexpr int PacketSize = Socket::GsoSize;
    std::vector<std::byte> data(PacketSize);
    for (int i = 0; i < PacketSize; ++i) {
        data[i] = static_cast<std::byte>(i % 256);
    }

    const ConnectionAddr dstAddr("127.0.0.1", 13200);
    auto result = src.SendTo(data, dstAddr);
    EXPECT_EQ(result, PacketSize);

    ConnectionAddr addr;
    std::vector<std::byte> data2(PacketSize);
    while (!dst.WaitRead()) { }
    result = dst.RecvFrom(data2, addr);
    EXPECT_EQ(result, PacketSize);

    EXPECT_TRUE(data <=> data2 == std::weak_ordering::equivalent);
}

#ifdef __linux__

TEST(SocketTest, GSOSendMsg)
{
    static constexpr auto TestTimeout = 10s;

    Socket src(ConnectionAddr("0.0.0.0", 13100));
    Socket dst1(ConnectionAddr("0.0.0.0", 13201));
    Socket dst2(ConnectionAddr("0.0.0.0", 13202));

    src.Init();
    dst1.Init();
    dst2.Init();

    constexpr int PacketSize = Socket::GsoSize;
    std::vector<std::byte> data(PacketSize);
    for (int i = 0; i < PacketSize; ++i) {
        data[i] = static_cast<std::byte>(i % 256);
    }

    const ConnectionAddr dstAddr1("127.0.0.1", 13201);
    const ConnectionAddr dstAddr2("127.0.0.1", 13202);
    OutgoingPacket::List sendPackets1;
    std::array<std::byte, PacketSize - 100> payload {};

    static constexpr int PacketNumber = Socket::UDPMaxSegments;
    for (int i = 0; i < PacketNumber; ++i) {
        auto packet = std::make_unique<Packet>(PacketSize);
        packet->SetPayload(payload);
        packet->SetAddr(dstAddr1);
        sendPackets1.push_back({ std::move(packet), false });

        packet = std::make_unique<Packet>(PacketSize);
        packet->SetPayload(payload);
        packet->SetAddr(dstAddr2);
        sendPackets1.push_back({ std::move(packet), false });
    }

    const auto result = src.SendMsg(sendPackets1, 0);
    EXPECT_EQ(result, PacketNumber * 2 * PacketSize);

    IPacket::List recvPackets {};
    for (int i = 0; i < PacketNumber; ++i) {
        auto packet = std::make_unique<Packet>(PacketSize);
        recvPackets.push_back(std::move(packet));
    }

    auto now = std::chrono::steady_clock::now();
    size_t recvSize = 0;
    while (recvSize < PacketNumber) {
        if (now + TestTimeout < std::chrono::steady_clock::now()) {
            EXPECT_EQ(recvSize, PacketNumber);
            break;
        }

        if (dst1.WaitRead()) {
            auto freePackets = dst1.RecvMsg(recvPackets, 0);
            recvSize += recvPackets.size();
            recvPackets.splice(std::move(freePackets));
        }
    }
    EXPECT_EQ(recvSize, PacketNumber);

    now = std::chrono::steady_clock::now();
    recvSize = 0;
    while (recvSize < PacketNumber) {
        if (now + TestTimeout < std::chrono::steady_clock::now()) {
            EXPECT_EQ(recvSize, PacketNumber);
            break;
        }

        if (dst2.WaitRead()) {
            auto freePackets = dst2.RecvMsg(recvPackets, 0);
            recvSize += recvPackets.size();
            recvPackets.splice(std::move(freePackets));
        }
    }
    EXPECT_EQ(recvSize, PacketNumber);
}

namespace {
    void SendThread(const ConnectionAddr& srcAddr, const ConnectionAddr& dstAddr, int PacketNumber)
    {
        Socket src(srcAddr);
        src.Init();

        constexpr int PacketSize = Socket::GsoSize;
        constexpr int PayloadSize = PacketSize - 100;
        std::array<std::byte, PayloadSize> payload {};

        OutgoingPacket::List sendPackets;
        for (int i = 0; i < PacketNumber; ++i) {
            auto packet = std::make_unique<Packet>(PacketSize);
            packet->SetPayload(payload);
            packet->SetAddr(dstAddr);
            sendPackets.push_back({ std::move(packet), false });
        }

        while (!sendPackets.empty()) {
            if (!src.WaitWrite()) {
                continue;
            }
            auto packets = sendPackets.TryGenerate(Socket::UDPMaxSegments);
            for (auto& packet : packets) {
                ZoneScopedN("SendQueueLoop");
                packet.SetSendTime(std::chrono::steady_clock::now());
            }
            const auto result = src.SendMsg(packets, 0);
            EXPECT_EQ(result, packets.size() * PacketSize);
        }
    }

    void RecvThread(const ConnectionAddr& dstAddr, int PacketNumber)
    {
        static constexpr auto TestTimeout = 10s;

        Socket dst(dstAddr);
        dst.Init();

        constexpr int PacketSize = 1500;

        IPacket::List recvPackets {};
        for (int i = 0; i < PacketNumber; ++i) {
            auto packet = std::make_unique<Packet>(PacketSize);
            recvPackets.push_back(std::move(packet));
        }

        const auto now = std::chrono::steady_clock::now();
        size_t recvSize = 0;
        while (std::cmp_less(recvSize, PacketNumber)) {
            if (now + TestTimeout < std::chrono::steady_clock::now()) {
                break;
            }

            if (!dst.WaitRead()) {
                continue;
            }

            auto freePackets = dst.RecvMsg(recvPackets, 0);
            recvSize += recvPackets.size();
            recvPackets.splice(std::move(freePackets));
        }
        EXPECT_EQ(recvSize, PacketNumber);
    }
} // namespace

// RecvMsg hands every buffer it did not fill back as free packets (the unused tail of
// each message plus all buffers of messages recvmmsg did not reach) via range splices.
// Every buffer must end up in exactly one of the two lists, the received ones in order.
TEST(SocketTest, RecvMsgReturnsUnusedBuffers)
{
    static constexpr auto TestTimeout = 10s;
    static constexpr int DatagramNumber = 5;
    // More than all recvmmsg slots can take, so a tail no message covers is left over.
    static constexpr size_t BufferNumber = (Socket::UDPMaxSegments * Socket::UDPMaxSegments) + 10;

    Socket src(ConnectionAddr("0.0.0.0", 13103));
    Socket dst(ConnectionAddr("0.0.0.0", 13203));
    src.Init();
    dst.Init();

    IPacket::List buffers;
    for (size_t i = 0; i < BufferNumber; ++i) {
        buffers.push_back(std::make_unique<Packet>(1500));
    }

    const ConnectionAddr dstAddr("127.0.0.1", 13203);
    for (int i = 0; i < DatagramNumber; ++i) {
        std::vector<std::byte> data(100, static_cast<std::byte>(i));
        ASSERT_EQ(src.SendTo(data, dstAddr), 100);
    }

    std::vector<std::byte> receivedTags;
    const auto deadline = std::chrono::steady_clock::now() + TestTimeout;
    while (std::cmp_less(receivedTags.size(), DatagramNumber) && std::chrono::steady_clock::now() < deadline) {
        if (!dst.WaitRead()) {
            continue;
        }

        std::set<const IPacket*> before;
        for (const auto& packet : buffers) {
            before.insert(packet.get());
        }

        auto freePackets = dst.RecvMsg(buffers, 0);

        ASSERT_EQ(buffers.size() + freePackets.size(), BufferNumber);
        std::set<const IPacket*> after;
        size_t iterated = 0;
        for (auto& packet : buffers) {
            after.insert(packet.get());
            receivedTags.push_back(packet->GetElement().front());
            ++iterated;
        }
        for (const auto& packet : freePackets) {
            after.insert(packet.get());
            ++iterated;
        }
        EXPECT_EQ(iterated, BufferNumber);
        EXPECT_EQ(after, before);

        buffers.splice(std::move(freePackets));
    }

    ASSERT_EQ(receivedTags.size(), DatagramNumber);
    for (int i = 0; i < DatagramNumber; ++i) {
        EXPECT_EQ(receivedTags[i], static_cast<std::byte>(i));
    }
}

TEST(SocketTest, GSOSendMsg2)
{
    ConnectionAddr src1("0.0.0.0", 13101);
    ConnectionAddr src2("0.0.0.0", 13102);
    ConnectionAddr dstAddr1("127.0.0.1", 13201);
    ConnectionAddr dstAddr2("127.0.0.1", 13202);
    ConnectionAddr dst1("0.0.0.0", 13201);
    ConnectionAddr dst2("0.0.0.0", 13202);

    constexpr int PacketNumber = 10000;

    std::jthread recvThread1(RecvThread, std::ref(dst1), PacketNumber);
    std::jthread recvThread2(RecvThread, std::ref(dst2), PacketNumber);
    std::this_thread::sleep_for(1s);
    std::jthread sendThread1(SendThread, std::ref(src1), std::ref(dstAddr1), PacketNumber);
    std::jthread sendThread2(SendThread, std::ref(src2), std::ref(dstAddr2), PacketNumber);

    sendThread1.join();
    sendThread2.join();
    recvThread1.join();
    recvThread2.join();
}

#endif

} // namespace FastTransport::Protocol
