#include "Socket.hpp"
#include "TestPacketSize.hpp"
#include <Tracy.hpp>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <compare>
#include <csignal>
#include <cstddef>
#include <exception>
#include <format>
#include <fstream>
#include <functional>
#include <limits>
#include <memory>
#include <pthread.h>
#include <set>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#ifdef __linux__
#include <netinet/in.h>
#include <netinet/udp.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

#include "ConnectionAddr.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "OutgoingPacket.hpp"
#include "Packet.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Protocol {

using namespace std::chrono_literals;

TEST(SocketTest, Socket)
{
    Socket src(ConnectionAddr("0.0.0.0", 13100), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket dst(ConnectionAddr("0.0.0.0", 13200), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);

    src.Init();
    dst.Init();

    const int PacketSize = FastTransport::Test::WireSize();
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

    Socket src(ConnectionAddr("0.0.0.0", 13100), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket dst1(ConnectionAddr("0.0.0.0", 13201), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket dst2(ConnectionAddr("0.0.0.0", 13202), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);

    src.Init();
    dst1.Init();
    dst2.Init();

    const int PacketSize = FastTransport::Test::WireSize();
    std::vector<std::byte> data(PacketSize);
    for (int i = 0; i < PacketSize; ++i) {
        data[i] = static_cast<std::byte>(i % 256);
    }

    const ConnectionAddr dstAddr1("127.0.0.1", 13201);
    const ConnectionAddr dstAddr2("127.0.0.1", 13202);
    OutgoingPacket::List sendPackets1;
    const std::vector<std::byte> payload(FastTransport::Test::PayloadSize());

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
    EXPECT_EQ(result.error, 0);
    EXPECT_EQ(result.bytes, PacketNumber * 2 * PacketSize);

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
        Socket src(srcAddr, FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
        src.Init();

        const int PacketSize = FastTransport::Test::WireSize();
        const std::vector<std::byte> payload(FastTransport::Test::PayloadSize());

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
            EXPECT_EQ(result.error, 0);
            EXPECT_EQ(result.bytes, packets.size() * PacketSize);
        }
    }

    void RecvThread(const ConnectionAddr& dstAddr, int PacketNumber)
    {
        static constexpr auto TestTimeout = 10s;

        Socket dst(dstAddr, FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
        dst.Init();

        const int PacketSize = FastTransport::Test::WireSize();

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

    Socket src(ConnectionAddr("0.0.0.0", 13103), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket dst(ConnectionAddr("0.0.0.0", 13203), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    src.Init();
    dst.Init();

    IPacket::List buffers;
    for (size_t i = 0; i < BufferNumber; ++i) {
        buffers.push_back(std::make_unique<Packet>(FastTransport::Test::WireSize()));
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
            receivedTags.push_back(packet->GetHeader().front());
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

// An error of sendmmsg used to throw, and the messages after it were not sent.
TEST(SocketTest, SendMsgSkipsARefusedAddress)
{
    static constexpr auto TestTimeout = 10s;
    static constexpr std::size_t PacketNumber = 10;

    Socket src(ConnectionAddr("127.0.0.1", 25700), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket dst(ConnectionAddr("127.0.0.1", 25701), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    src.Init();
    dst.Init();

    // A broadcast address, and the socket has no SO_BROADCAST.
    const ConnectionAddr refused("127.255.255.255", 25701);
    const ConnectionAddr good("127.0.0.1", 25701);
    OutgoingPacket::List sendPackets;
    for (std::size_t i = 0; i < PacketNumber; ++i) {
        for (const auto& address : { refused, good }) {
            auto packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
            packet->SetPayloadSize(packet->GetCapacity());
            packet->SetAddr(address);
            sendPackets.push_back({ std::move(packet), false });
        }
    }

    const auto result = src.SendMsg(sendPackets, 0);
    EXPECT_EQ(result.error, EACCES);
    EXPECT_EQ(result.bytes, PacketNumber * FastTransport::Test::WireSize());

    IPacket::List recvPackets;
    for (std::size_t i = 0; i < Socket::UDPMaxSegments; ++i) {
        recvPackets.push_back(std::make_unique<Packet>(FastTransport::Test::WireSize()));
    }
    std::size_t received = 0;
    const auto deadline = std::chrono::steady_clock::now() + TestTimeout;
    while (received < PacketNumber && std::chrono::steady_clock::now() < deadline) {
        if (dst.WaitRead()) {
            auto freePackets = dst.RecvMsg(recvPackets, 0);
            received += recvPackets.size();
            recvPackets.splice(std::move(freePackets));
        }
    }
    EXPECT_EQ(received, PacketNumber);
}

// select returns EINTR for each signal, which used to throw.
TEST(SocketTest, SignalDoesNotEndTheWait)
{
    Socket socket(ConnectionAddr("127.0.0.1", 25702), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    socket.Init();

    struct sigaction action {};
    struct sigaction before {};
    action.sa_handler = [](int) { }; // NOLINT(cppcoreguidelines-pro-type-union-access)
    ASSERT_EQ(sigaction(SIGUSR1, &action, &before), 0);

    std::atomic<bool> running { false };
    std::atomic<bool> failed { false };
    std::jthread waiter([&](const std::stop_token& stop) {
        try {
            while (!stop.stop_requested()) {
                running = true;
                (void)socket.WaitRead();
                (void)socket.WaitWrite();
            }
        } catch (const std::exception&) {
            failed = true;
        }
    });
    while (!running) {
        std::this_thread::yield();
    }
    for (int i = 0; i < 50; ++i) {
        (void)pthread_kill(waiter.native_handle(), SIGUSR1);
        std::this_thread::sleep_for(1ms);
    }
    waiter.request_stop();
    waiter.join();

    EXPECT_EQ(sigaction(SIGUSR1, &before, nullptr), 0);
    EXPECT_FALSE(failed);
}

namespace {
    // The kernel never grants this much: besides the sysctl, INT_MAX / 2 is its limit.
    constexpr int TooLargeBuffer = 1024 * 1024 * 1024;
} // namespace

// setsockopt succeeds when the kernel cuts the size, so nobody noticed.
TEST(SocketTest, WarnsAboutCutBuffers)
{
    Socket socket(ConnectionAddr("127.0.0.1", 25703), FastTransport::Test::WireSize(), TooLargeBuffer);
    socket.Init();

    const std::string warning = socket.GetBufferWarning().value_or("");
    EXPECT_TRUE(warning.contains("net.core.rmem_max")) << warning;
    EXPECT_TRUE(warning.contains("net.core.wmem_max")) << warning;
    EXPECT_TRUE(warning.contains("instead of 1073741824 bytes")) << warning;
}

TEST(SocketTest, NoWarningIfTheBuffersFit)
{
    Socket socket(ConnectionAddr("127.0.0.1", 25703), FastTransport::Test::WireSize(), 64 * 1024);
    socket.Init();

    EXPECT_EQ(socket.GetBufferWarning().value_or(""), "");
}

// The kernel reports twice the size.
TEST(SocketTest, ReportsTheUsableBufferSize)
{
    int limit = 0;
    std::ifstream file("/proc/sys/net/core/rmem_max");
    if (!(file >> limit)) {
        GTEST_SKIP() << "this kernel does not show net.core.rmem_max in a network namespace";
    }

    Socket socket(ConnectionAddr("127.0.0.1", 25703), FastTransport::Test::WireSize(), TooLargeBuffer);
    socket.Init();

    const int expected = std::min(limit, std::numeric_limits<int>::max() / 2);
    const std::string warning = socket.GetBufferWarning().value_or("");
    EXPECT_TRUE(warning.contains(std::format("receive {} instead of", expected))) << warning;
}

// It has several sockets. With large limits this checks only that there is no false warning.
TEST(SocketTest, QueueWarnsOnce)
{
    std::string expected;
    {
        Socket socket(ConnectionAddr("127.0.0.1", 25703), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
        socket.Init();
        expected = socket.GetBufferWarning().value_or("");
    }

    constexpr int QueueSize = 1000;
    UDPQueue queue(ConnectionAddr("127.0.0.1", 25704), FastTransport::Test::PayloadSize(), 2, QueueSize, QueueSize);
    testing::internal::CaptureStdout();
    queue.Init();
    const std::string output = testing::internal::GetCapturedStdout();

    if (expected.empty()) {
        EXPECT_FALSE(output.contains("the kernel cut the socket buffers")) << output;
    } else {
        EXPECT_TRUE(output.contains(expected)) << output;
        EXPECT_EQ(output.find(expected), output.rfind(expected)) << output;
    }
}

namespace {
    struct SizeCase {
        std::size_t sent;
        PacketType type;
        std::size_t payloadSize; // what the header says
        bool valid;
    } __attribute__((aligned(32)));

    // The first `size` bytes of a packet.
    std::vector<std::byte> MakeDatagram(std::size_t size, PacketType type, std::size_t payloadSize)
    {
        Packet packet(FastTransport::Test::WireSize());
        packet.SetMagic();
        packet.SetPacketType(type);
        packet.SetPayloadSize(payloadSize);
        // Not GetPayload: the header may tell more than there is.
        std::vector<std::byte> data;
        data.append_range(packet.GetHeader());
        data.append_range(packet.GetPayloadBuffer());
        data.resize(size);
        return data;
    }

    // Waits for one message. `buffers` keeps the packets it filled, none after a
    // timeout; the others are returned.
    IPacket::List ReceiveMessage(const Socket& socket, IPacket::List& buffers)
    {
        static constexpr auto TestTimeout = 10s;
        const auto deadline = std::chrono::steady_clock::now() + TestTimeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (socket.WaitRead()) {
                return socket.RecvMsg(buffers, 0);
            }
        }
        IPacket::List freePackets;
        freePackets.splice(std::move(buffers));
        return freePackets;
    }
} // namespace

// The rest of a short datagram used to be taken from the packet that was in the
// buffer before, and a payload size over the buffer was believed.
TEST(SocketTest, ReceivedSizeIsChecked)
{
    Socket src(ConnectionAddr("0.0.0.0", 13104), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket dst(ConnectionAddr("0.0.0.0", 13204), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    src.Init();
    dst.Init();
    const ConnectionAddr dstAddr("127.0.0.1", 13204);

    IPacket::List buffers;
    for (std::size_t i = 0; i < Socket::UDPMaxSegments; ++i) {
        buffers.push_back(std::make_unique<Packet>(FastTransport::Test::WireSize()));
    }

    const auto wireSize = static_cast<std::size_t>(FastTransport::Test::WireSize());
    const std::vector<SizeCase> cases {
        { .sent = 4, .type = PacketType::Data, .payloadSize = 0, .valid = false },
        { .sent = HeaderSize - 1, .type = PacketType::Data, .payloadSize = 0, .valid = false },
        { .sent = 100, .type = PacketType::Data, .payloadSize = 1000, .valid = false },
        { .sent = wireSize, .type = PacketType::Data, .payloadSize = 65535, .valid = false },
        { .sent = wireSize, .type = PacketType::Data, .payloadSize = wireSize - HeaderSize, .valid = true },
        { .sent = 120, .type = PacketType::Data, .payloadSize = 100, .valid = true },
        { .sent = 120, .type = PacketType::Sack, .payloadSize = 6, .valid = false },
        { .sent = 120, .type = PacketType::Sack, .payloadSize = 8, .valid = true },
    };
    for (const auto& sizeCase : cases) {
        for (auto& packet : buffers) {
            packet->SetMagic();
            packet->SetPacketType(PacketType::Data);
            packet->SetPayloadSize(FastTransport::Test::PayloadSize());
        }

        const auto data = MakeDatagram(sizeCase.sent, sizeCase.type, sizeCase.payloadSize);
        ASSERT_EQ(src.SendTo(data, dstAddr), static_cast<int>(data.size()));

        auto freePackets = ReceiveMessage(dst, buffers);
        ASSERT_EQ(buffers.size(), 1U);
        EXPECT_EQ(buffers.size() + freePackets.size(), Socket::UDPMaxSegments);
        EXPECT_EQ(buffers.front()->IsValid(), sizeCase.valid) << "sent " << sizeCase.sent << ", payload size " << sizeCase.payloadSize;
        buffers.splice(std::move(freePackets));
    }
}

namespace {
    // Sends `count` datagrams of `size` bytes, the last one of `lastSize`, so that the kernel
    // may give them as one message. Their numbers count from 0. False if it cannot.
    bool SendJoined(const ConnectionAddr& destination, int size, int count, int lastSize)
    {
        std::vector<std::byte> data;
        for (int i = 0; i < count; ++i) {
            const int length = i + 1 == count ? lastSize : size;
            Packet packet(FastTransport::Test::WireSize());
            packet.SetMagic();
            packet.SetPacketType(PacketType::Data);
            packet.SetSeqNumber(static_cast<SeqNumberType>(i));
            const std::vector<std::byte> payload(length - HeaderSize, static_cast<std::byte>(i + 1));
            packet.SetPayload(payload);
            data.append_range(FastTransport::Test::GetBytes(packet));
        }
        const int file = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0); // NOLINT(bugprone-signed-bitwise, hicpp-signed-bitwise)
        const bool isSet = setsockopt(file, SOL_UDP, UDP_SEGMENT, &size, sizeof(size)) == 0;
        const auto sent = sendto(file, data.data(), data.size(), 0, reinterpret_cast<const sockaddr*>(&destination.GetAddr()), sizeof(sockaddr_in)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        close(file);
        return isSet && std::cmp_equal(sent, data.size());
    }
} // namespace

// The payload of a packet of whole pages does not lie behind its header. What is sent is the
// same: a side with the one layout understands the other.
TEST(SocketTest, PayloadApartFromTheHeader)
{
    static constexpr std::size_t PayloadSize = 2 * PageSize;
    static constexpr std::size_t Count = 40;
    static constexpr std::size_t ShortSize = 5000;
    static constexpr int PacketSize = GetPacketSize(PayloadSize);
    Socket src(ConnectionAddr("0.0.0.0", 13106), PacketSize, Socket::DefaultBufferSize);
    Socket dst(ConnectionAddr("0.0.0.0", 13206), PacketSize, Socket::DefaultBufferSize);
    src.Init();
    dst.Init();

    const auto create = [](bool apart, std::size_t count) {
        if (apart) {
            return UDPQueue::CreateBuffers(count, PayloadSize);
        }
        IPacket::List packets;
        for (std::size_t i = 0; i < count; ++i) {
            packets.push_back(std::make_unique<Packet>(PacketSize));
        }
        return packets;
    };
    for (const auto& [sentApart, receivedApart] : { std::pair(true, true), std::pair(true, false), std::pair(false, true) }) {
        OutgoingPacket::List sent;
        std::size_t number = 0;
        for (auto& packet : create(sentApart, Count)) {
            packet->SetMagic();
            packet->SetPacketType(PacketType::Data);
            packet->SetSeqNumber(static_cast<SeqNumberType>(number));
            // Every tenth is short: it ends a message.
            packet->SetPayload(std::vector<std::byte>(number % 10 == 9 ? ShortSize : PayloadSize, static_cast<std::byte>(number + 1)));
            packet->SetAddr(ConnectionAddr("127.0.0.1", 13206));
            sent.push_back(OutgoingPacket(std::move(packet), true));
            ++number;
        }
        const auto result = src.SendMsg(sent, 0);
        EXPECT_EQ(result.error, 0);
        EXPECT_EQ(result.bytes, (Count * HeaderSize) + (Count / 10 * ((9 * PayloadSize) + ShortSize)));

        std::set<SeqNumberType> numbers;
        while (numbers.size() < Count) {
            auto buffers = create(receivedApart, 4 * dst.GetMaxSegments());
            const auto freePackets = ReceiveMessage(dst, buffers);
            ASSERT_FALSE(buffers.empty()) << "only " << numbers.size();
            EXPECT_EQ(buffers.size() + freePackets.size(), 4 * dst.GetMaxSegments());
            for (auto& packet : buffers) {
                ASSERT_TRUE(packet->IsValid());
                const auto seq = packet->GetSeqNumber();
                EXPECT_TRUE(numbers.insert(seq).second);
                const auto payload = packet->GetPayload();
                EXPECT_EQ(payload.size(), seq % 10 == 9 ? ShortSize : PayloadSize);
                EXPECT_TRUE(std::ranges::all_of(payload, [seq](std::byte byte) { return byte == static_cast<std::byte>(seq + 1); })) << seq;
            }
        }
    }
}

// The kernel joins datagrams of one size (UDP_GRO), so a buffer may hold several short ones,
// such as requests or acknowledgements. Also more of them than there are packets.
TEST(SocketTest, JoinedShortDatagramsAreTakenApart)
{
    static constexpr int DatagramSize = 100;
    static constexpr int LastSize = 60;
    static constexpr int DatagramNumber = 60;

    Socket dst(ConnectionAddr("0.0.0.0", 13205), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    dst.Init();
    ASSERT_TRUE(SendJoined(ConnectionAddr("127.0.0.1", 13205), DatagramSize, DatagramNumber, LastSize));

    IPacket::List received;
    int calls = 0;
    while (received.size() < DatagramNumber) {
        auto buffers = FastTransport::Test::CreateBuffers(dst.GetMaxSegments());
        const auto freePackets = ReceiveMessage(dst, buffers);
        ASSERT_FALSE(buffers.empty()) << "only " << received.size() << " datagrams";
        EXPECT_EQ(buffers.size() + freePackets.size(), dst.GetMaxSegments());
        received.splice(std::move(buffers));
        ++calls;
    }
    if (calls == DatagramNumber) {
        GTEST_SKIP() << "the kernel did not join the datagrams";
    }

    EXPECT_EQ(received.size(), DatagramNumber);
    SeqNumberType number = 0;
    for (const auto& packet : received) {
        ASSERT_TRUE(packet->IsValid()) << number;
        EXPECT_EQ(packet->GetSeqNumber(), number);
        ++number;
        const auto payload = packet->GetPayload();
        EXPECT_EQ(payload.size(), (number == DatagramNumber ? LastSize : DatagramSize) - HeaderSize);
        EXPECT_TRUE(std::ranges::all_of(payload, [number](std::byte byte) { return byte == static_cast<std::byte>(number); }));
    }
    EXPECT_FALSE(dst.WaitRead());
}

// The read thread asks nothing else before, so it would spin if the call did not wait.
TEST(SocketTest, RecvMsgWaitsForTheFirstDatagram)
{
    Socket dst(ConnectionAddr("127.0.0.1", 13210), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    dst.Init();
    auto buffers = FastTransport::Test::CreateBuffers(dst.GetMaxSegments());

    const auto start = std::chrono::steady_clock::now();
    const auto freePackets = dst.RecvMsg(buffers, 0);

    // The kernel counts in ticks, so it may end a little early.
    EXPECT_GE(std::chrono::steady_clock::now() - start, Socket::ReceivePatience / 2);
    EXPECT_TRUE(buffers.empty());
    EXPECT_EQ(freePackets.size(), dst.GetMaxSegments());
}

// A packet took its full size on the network, whatever was in it.
TEST(SocketTest, OnlyWhatAPacketHoldsIsSent)
{
    const std::size_t full = FastTransport::Test::PayloadSize();
    Socket src(ConnectionAddr("127.0.0.1", 13107), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket dst(ConnectionAddr("127.0.0.1", 13209), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    src.Init();
    dst.Init();

    // Short ones first, last, in the middle and one after another.
    const std::vector<std::size_t> sizes { 0, full, full, 10, 10, 700, full, full, full, 1, full, full - 1 };
    OutgoingPacket::List packets;
    std::size_t bytes = 0;
    for (const auto size : sizes) {
        auto packet = std::make_unique<Packet>(FastTransport::Test::WireSize());
        packet->SetMagic();
        packet->SetPacketType(PacketType::Data);
        packet->SetSeqNumber(static_cast<SeqNumberType>(packets.size()));
        const std::vector<std::byte> payload(size, static_cast<std::byte>(packets.size() + 1));
        packet->SetPayload(payload);
        packet->SetAddr(ConnectionAddr("127.0.0.1", 13209));
        packets.push_back({ std::move(packet), false });
        bytes += HeaderSize + size;
    }
    const auto result = src.SendMsg(packets, 0);
    EXPECT_EQ(result.error, 0);
    EXPECT_EQ(result.bytes, bytes);

    IPacket::List received;
    while (received.size() < sizes.size()) {
        auto buffers = FastTransport::Test::CreateBuffers(4 * dst.GetMaxSegments());
        (void)ReceiveMessage(dst, buffers);
        ASSERT_FALSE(buffers.empty()) << "only " << received.size() << " packets";
        received.splice(std::move(buffers));
    }
    ASSERT_EQ(received.size(), sizes.size());
    std::size_t index = 0;
    for (const auto& packet : received) {
        ASSERT_TRUE(packet->IsValid()) << index;
        EXPECT_EQ(packet->GetSeqNumber(), index);
        EXPECT_EQ(packet->GetPayload().size(), sizes.at(index));
        ++index;
        EXPECT_TRUE(std::ranges::all_of(packet->GetPayload(), [index](std::byte byte) { return byte == static_cast<std::byte>(index); }));
    }
}

// select may report data that is gone by the time of the call. That ended a Debug build.
TEST(SocketTest, RecvMsgWithoutDataReturnsAllBuffers)
{
    Socket dst(ConnectionAddr("0.0.0.0", 13206), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    dst.Init();

    IPacket::List buffers;
    std::set<const IPacket*> before;
    for (std::size_t i = 0; i < Socket::UDPMaxSegments; ++i) {
        buffers.push_back(std::make_unique<Packet>(FastTransport::Test::WireSize()));
        before.insert(buffers.back().get());
    }

    const auto freePackets = dst.RecvMsg(buffers, 0);

    EXPECT_TRUE(buffers.empty());
    EXPECT_EQ(buffers.size(), 0U);
    EXPECT_EQ(freePackets.size(), Socket::UDPMaxSegments);
    std::set<const IPacket*> after;
    for (const auto& packet : freePackets) {
        after.insert(packet.get());
    }
    EXPECT_EQ(after, before);
}

// A datagram larger than all buffers of a message used to throw.
TEST(SocketTest, TruncatedMessageIsInvalid)
{
    ASSERT_LT(Socket::UDPMaxSegments * HeaderSize, static_cast<std::size_t>(FastTransport::Test::WireSize()));

    Socket src(ConnectionAddr("0.0.0.0", 13105), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    Socket dst(ConnectionAddr("0.0.0.0", 13207), FastTransport::Test::WireSize(), Socket::DefaultBufferSize);
    src.Init();
    dst.Init();

    IPacket::List buffers;
    std::set<const IPacket*> before;
    for (std::size_t i = 0; i < dst.GetMaxSegments(); ++i) {
        buffers.push_back(std::make_unique<Packet>(static_cast<int>(HeaderSize)));
        before.insert(buffers.back().get());
    }

    // The first buffer gets a complete header without a payload: only the size makes it invalid.
    const auto data = MakeDatagram(FastTransport::Test::WireSize(), PacketType::Data, 0);
    ASSERT_EQ(src.SendTo(data, ConnectionAddr("127.0.0.1", 13207)), FastTransport::Test::WireSize());

    const auto freePackets = ReceiveMessage(dst, buffers);

    EXPECT_EQ(buffers.size(), dst.GetMaxSegments());
    EXPECT_TRUE(freePackets.empty());
    std::set<const IPacket*> after;
    for (const auto& packet : buffers) {
        after.insert(packet.get());
        EXPECT_FALSE(packet->IsValid());
    }
    EXPECT_EQ(after, before);
}

// The two programs were started with different sizes. Neither may take a part of a
// packet for a whole one, and the one with the larger packets must not take the first packet
// of the other either: it would connect, and none of its large packets would arrive.
TEST(SocketTest, ConnectionWithAnotherPacketSizeDoesNotBegin)
{
    using FastTransport::Protocol::DefaultPayloadSize;
    using FastTransport::Protocol::LargestPayloadSize;
    for (const auto type : { PacketType::Syn, PacketType::SynAck }) {
        for (const auto& [sent, expected] : { std::pair { LargestPayloadSize, DefaultPayloadSize }, std::pair { DefaultPayloadSize, LargestPayloadSize }, std::pair { DefaultPayloadSize, DefaultPayloadSize } }) {
            const auto sentSize = FastTransport::Protocol::GetPacketSize(sent);
            Socket src(ConnectionAddr("127.0.0.1", 13106), sentSize, Socket::DefaultBufferSize);
            Socket dst(ConnectionAddr("127.0.0.1", 13208), FastTransport::Protocol::GetPacketSize(expected), Socket::DefaultBufferSize);
            src.Init();
            dst.Init();
            OutgoingPacket::List packets;
            auto packet = std::make_unique<Packet>(sentSize);
            packet->SetMagic();
            packet->SetPacketType(type);
            packet->SetPayloadSize(0);
            packet->SetAddr(ConnectionAddr("127.0.0.1", 13208));
            packets.push_back({ std::move(packet), false });
            const auto result = src.SendMsg(packets, 0);
            ASSERT_EQ(result.error, 0);
            EXPECT_EQ(result.bytes, sentSize);

            auto received = FastTransport::Protocol::UDPQueue::CreateBuffers(Socket::UDPMaxSegments, expected);
            testing::internal::CaptureStdout();
            (void)ReceiveMessage(dst, received);
            const std::string output = testing::internal::GetCapturedStdout();
            ASSERT_FALSE(received.empty());
            for (const auto& packet : received) {
                EXPECT_EQ(packet->IsValid(), sent == expected);
            }
            EXPECT_EQ(output.contains("the same --packet-size"), sent != expected) << output;
        }
    }
}

#endif

} // namespace FastTransport::Protocol
