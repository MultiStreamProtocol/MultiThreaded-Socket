#include "Socket.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <format>
#include <functional>
#include <numeric>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#ifdef __linux__
#include <array>
#include <cerrno>
#include <linux/sock_diag.h>
#include <memory>
#include <netinet/in.h>
#include <netinet/udp.h>
#include <ranges>
#include <sys/socket.h>
#include <system_error>

#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "Logger.hpp"
#include "OutgoingPacket.hpp"

static constexpr size_t ControlMessageSpace { CMSG_SPACE(sizeof(int)) + CMSG_SPACE(sizeof(struct in_pktinfo)) + CMSG_SPACE(sizeof(struct in6_pktinfo)) + CMSG_SPACE(sizeof(uint16_t)) };

#if defined(UDP_MAX_SEGMENTS) and UDP_MAX_SEGMENTS != 64
#error "Unexpected UDP_MAX_SEGMENTS size"
#endif

#endif

namespace FastTransport::Protocol {

namespace {
    // A packet takes at most so many parts of a message.
    constexpr std::size_t PacketParts = 2;

    bool BeginsConnection(const IPacket& packet)
    {
        return packet.GetPacketType() == PacketType::Syn || packet.GetPacketType() == PacketType::SynAck;
    }
} // namespace

Datagram GetDatagram(IPacket& packet)
{
    return { .header = packet.GetHeader(), .payload = BeginsConnection(packet) ? packet.GetPayloadBuffer() : packet.GetPayload() };
}

void Socket::Init()
{
    // create a UDP socket
    _socket = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, IPPROTO_UDP);
    if (_socket == INVALID_SOCKET) {
        throw std::runtime_error("socket");
    }

#ifdef WIN32
    u_long mode = 1; // 1 to enable non-blocking socket
    ioctlsocket(_socket, FIONBIO, &mode); // NOLINT
#elif __APPLE__
    fcntl(_socket, F_SETFL, O_NONBLOCK); // NOLINT
#else
    // It waits only to receive (RecvMsg).
    const timeval patience { .tv_sec = 0, .tv_usec = std::chrono::microseconds(ReceivePatience).count() };
    if (setsockopt(_socket, SOL_SOCKET, SO_RCVTIMEO, &patience, sizeof(patience)) != 0) {
        throw std::runtime_error("Socket: failed to set SO_RCVTIMEO");
    }
#endif

    int result = setsockopt(_socket, SOL_SOCKET, SO_RCVBUF, reinterpret_cast<const char*>(&_bufferSize), sizeof(_bufferSize)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    if (result != 0) {
        throw std::runtime_error("Socket: failed to set SO_RCVBUF");
    }

    result = setsockopt(_socket, SOL_SOCKET, SO_SNDBUF, reinterpret_cast<const char*>(&_bufferSize), sizeof(_bufferSize)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    if (result != 0) {
        throw std::runtime_error("Socket: failed to set SO_SNDBUF");
    }

#ifdef __linux__
    result = setsockopt(_socket, SOL_UDP, UDP_SEGMENT, &_packetSize, sizeof(_packetSize));
    if (result != 0) {
        throw std::runtime_error("Socket: failed to set UDP_SEGMENT");
    }

    int gro = 1;
    result = setsockopt(_socket, IPPROTO_UDP, UDP_GRO, &gro, sizeof(gro));
    if (result != 0) {
        throw std::runtime_error("Socket: failed to set UDP_SEGMENT");
    }

    // Note for documentation: Using this feature requires using the fq queue discipline, which can be activated per interface using something like this:
    // tc qdisc add dev eth0 root fq
    int bytesPerSecond = 1024 * 1024 * 1000;
    result = setsockopt(_socket, SOL_SOCKET, SO_MAX_PACING_RATE, &bytesPerSecond, sizeof(bytesPerSecond));
    if (result != 0) {
        throw std::runtime_error("Socket: failed to set SO_MAX_PACING_RATE");
    }
#endif

    // bind socket to port
    if (bind(_socket, reinterpret_cast<const sockaddr*>(&_address.GetAddr()), sizeof(sockaddr)) != 0) { // NOLINT
        throw std::runtime_error("Socket: failed to bind");
    }

    constexpr size_t MaxRecvMessages = 64;
    _recvIov.resize(MaxRecvMessages * GetMaxSegments() * PacketParts);
    _recvControl.resize(ControlMessageSpace * MaxRecvMessages);
    _recvAddresses.resize(MaxRecvMessages);
    _recvMessages.resize(MaxRecvMessages);
}

int Socket::SendTo(std::span<const std::byte> buffer, const ConnectionAddr& addr) const
{
    return sendto(_socket, reinterpret_cast<const char*>(buffer.data()), buffer.size(), 0, reinterpret_cast<const struct sockaddr*>(&addr.GetAddr()), sizeof(sockaddr_in)); // NOLINT
}

#ifdef __linux__

namespace {
    // Any other error of sendmmsg or recvmmsg may pass, e.g. one that comes from the network.
    bool IsProcessBug(int error)
    {
        return error == EBADF || error == ENOTSOCK || error == EFAULT;
    }

    // option: SO_RCVBUF or SO_SNDBUF.
    int GetBufferSize(int descriptor, int option)
    {
        int size = 0;
        socklen_t length = sizeof(size);
        if (getsockopt(descriptor, SOL_SOCKET, option, &size, &length) != 0) {
            throw std::runtime_error("Socket: failed to get the buffer size");
        }
        // Linux doubles the size it was asked for, for its own bookkeeping, and reports that.
        return size / 2;
    }

    // Returns how many it took: one if the payload follows the header, as it does unless it
    // begins at a page.
    std::size_t SetParts(std::span<iovec> parts, std::span<const std::byte> header, std::span<const std::byte> payload)
    {
        auto* const begin = const_cast<std::byte*>(header.data()); // NOLINT(cppcoreguidelines-pro-type-const-cast): to send, it only reads them
        if (payload.empty() || std::to_address(header.end()) == payload.data()) {
            parts[0] = { .iov_base = begin, .iov_len = header.size() + payload.size() };
            return 1;
        }
        parts[0] = { .iov_base = begin, .iov_len = header.size() };
        parts[1] = { .iov_base = const_cast<std::byte*>(payload.data()), .iov_len = payload.size() }; // NOLINT(cppcoreguidelines-pro-type-const-cast)
        return PacketParts;
    }

    // The kernel may join datagrams of one size (UDP_GRO), and tells that size then.
    // It is the only control message the socket asks for.
    std::size_t GetDatagramSize(const mmsghdr& message)
    {
        const cmsghdr* control = CMSG_FIRSTHDR(&message.msg_hdr); // NOLINT
        if (control != nullptr && control->cmsg_level == SOL_UDP && control->cmsg_type == UDP_GRO) {
            int size = 0;
            std::memcpy(&size, CMSG_DATA(control), sizeof(size)); // NOLINT
            return static_cast<std::size_t>(size);
        }
        return message.msg_len;
    }
} // namespace

std::optional<std::string> Socket::GetBufferWarning() const
{
    const int receiveSize = GetBufferSize(_socket, SO_RCVBUF);
    const int sendSize = GetBufferSize(_socket, SO_SNDBUF);

    std::string cut;
    if (receiveSize < _bufferSize) {
        cut = std::format("receive {} instead of {} bytes (net.core.rmem_max)", receiveSize, _bufferSize);
    }
    if (sendSize < _bufferSize) {
        if (!cut.empty()) {
            cut += ", ";
        }
        cut += std::format("send {} instead of {} bytes (net.core.wmem_max)", sendSize, _bufferSize);
    }
    if (cut.empty()) {
        return std::nullopt;
    }

    return std::format("the kernel cut the socket buffers, which can slow the connection down: {}; see SimpleNetworkProtocol/sysctl.conf", cut);
}

std::uint32_t Socket::GetDroppedPackets() const
{
    std::array<std::uint32_t, SK_MEMINFO_VARS> info {};
    socklen_t length = sizeof(info);
    if (getsockopt(_socket, SOL_SOCKET, SO_MEMINFO, info.data(), &length) != 0) {
        throw std::runtime_error("Socket: failed to get the number of dropped packets");
    }
    return info[SK_MEMINFO_DROPS];
}

Socket::SendResult Socket::SendMsg(const OutgoingPacket::List& packets, size_t index, SendBuffers& buffers) const
{
    ZoneScopedN("Socket::SendMsg");
    // The kernel cuts a message into packets of _packetSize, and only the last one may be
    // shorter. It takes less than 64 KB.
    const std::size_t maxMessagePackets = std::min<std::size_t>(UDPMaxSegments, 65000 / GetPacketSize());

    buffers.addresses.clear();
    buffers.messages.clear();
    // The messages point into the first two: they must not move.
    buffers.iov.resize(packets.size() * PacketParts);
    buffers.addresses.reserve(packets.size());

    // Packets to one address follow each other: a message is as many as it takes, or ends
    // with a short one.
    [[maybe_unused]] std::size_t size = 0;
    auto freeParts = std::span(buffers.iov);
    std::size_t messagePackets = 0;
    std::size_t lastSize = 0;
    for (const OutgoingPacket& outgoing : packets) {
        const auto& packet = outgoing.GetPacket();
        auto destination = packet->GetDstAddr();
        destination.SetPort(destination.GetPort() + index);

        if (buffers.messages.empty() || messagePackets == maxMessagePackets || lastSize < GetPacketSize() || !(buffers.addresses.back() == destination)) {
            buffers.addresses.push_back(destination);
            buffers.messages.push_back(mmsghdr {
                .msg_hdr = {
                    .msg_name = const_cast<void*>(static_cast<const void*>(&buffers.addresses.back().GetAddr())), // NOLINT(cppcoreguidelines-pro-type-const-cast)
                    .msg_namelen = sizeof(sockaddr),
                    .msg_iov = freeParts.data(),
                },
            });
            messagePackets = 0;
        }

        const auto datagram = GetDatagram(*packet);
        lastSize = datagram.header.size() + datagram.payload.size();
        size += lastSize;
        const std::size_t parts = SetParts(freeParts, datagram.header, datagram.payload);
        freeParts = freeParts.subspan(parts);
        buffers.messages.back().msg_hdr.msg_iovlen += parts;
        ++messagePackets;
    }

    SendResult sendResult;
    std::size_t messageIndex = 0;
    while (messageIndex < buffers.messages.size()) {
        ZoneScopedN("sendmmsg");
        const int result = sendmmsg(_socket, &buffers.messages[messageIndex], buffers.messages.size() - messageIndex, MSG_DONTWAIT);
        if (result < 0) {
            const int error = errno;
            if (error == EINTR) {
                continue;
            }
            if (IsProcessBug(error)) {
                throw std::system_error(error, std::generic_category(), "sendmmsg");
            }
            if (sendResult.error == 0) {
                sendResult.error = error;
            }
            // Its msg_len stays 0. The next one may go to another address.
            ++messageIndex;
            continue;
        }

        messageIndex += result;
    }

    for (const auto& header : buffers.messages) {
        sendResult.bytes += header.msg_len;
    }
    assert(sendResult.error != 0 || sendResult.bytes == size);

    return sendResult;
}

#endif

int Socket::RecvFrom(std::span<std::byte> buffer, ConnectionAddr& connectionAddr) const
{
    socklen_t len = sizeof(sockaddr_storage);
    sockaddr_storage addr {};
    int receivedBytes = recvfrom(_socket, reinterpret_cast<char*>(buffer.data()), buffer.size(), 0, reinterpret_cast<struct sockaddr*>(&addr), &len); // NOLINT
    connectionAddr = ConnectionAddr(addr);
    return receivedBytes;
}

#ifdef __linux__

void Socket::TakeApart(IPacket::List& free, IPacket::List& filled) const
{
    while (!_joined.empty()) {
        auto& joined = _joined.front();
        while (joined.taken < joined.data.size()) {
            if (free.empty()) {
                return;
            }
            auto packets = free.TryGenerate(1);
            auto& packet = *packets.front();
            const auto left = std::span(joined.data).subspan(joined.taken);
            const auto datagram = left.first(std::min(left.size(), joined.datagramSize));
            packet.SetDatagram(datagram);
            packet.SetAddr(joined.source);
            joined.taken += datagram.size();
            filled.splice(std::move(packets));
        }
        _joined.pop_front();
    }
}

void Socket::LogOtherSize(std::size_t size) const
{
    // Once: anyone can send such a datagram.
    if (!std::exchange(_otherSizeLogged, true)) {
        LOGGER() << "received a packet of " << size << " bytes, but this side uses " << GetPacketSize() << ": start both programs with the same --packet-size";
    }
}

[[nodiscard]] IPacket::List Socket::RecvMsg(IPacket::List& packets, size_t index) const
{
    ZoneScopedN("Socket::RecvMsg");
    IPacket::List freePackets;
    if (!_joined.empty()) {
        freePackets.splice(std::move(packets));
        TakeApart(freePackets, packets);
        return freePackets;
    }
    // Each message needs that many packets, and to look at a packet that is not in the
    // CPU cache costs hundreds of cycles. So not for all messages, as only a few come at once.
    const size_t segments = GetMaxSegments();
    const size_t messagesSize = std::min(packets.size() / segments, _nextRecvMessages);

    if (messagesSize == 0) {
        freePackets.splice(std::move(packets));
        return freePackets;
    }

    auto packetIt = packets.begin();
    for (size_t i = 0; i < messagesSize; i++) {
        const auto iovSpan = std::span(_recvIov).subspan(i * segments * PacketParts, segments * PacketParts);
        std::size_t parts = 0;
        const auto ctrlSpan = std::span(_recvControl).subspan(i * ControlMessageSpace, ControlMessageSpace);
        for (size_t j = 0; j < segments; j++, ++packetIt) {
            parts += SetParts(iovSpan.subspan(parts), (*packetIt)->GetHeader(), (*packetIt)->GetPayloadBuffer());
        }
        _recvMessages[i].msg_hdr = msghdr {
            .msg_name = &_recvAddresses[i],
            .msg_namelen = sizeof(sockaddr),
            .msg_iov = iovSpan.data(),
            .msg_iovlen = parts,
            .msg_control = ctrlSpan.data(),
            .msg_controllen = ControlMessageSpace,
            .msg_flags = 0,
        };
    }

    timespec time {
        .tv_sec = 1,
    };

    int result = 0;
    {
        ZoneScopedN("recvmmsg");
        result = recvmmsg(_socket, _recvMessages.data(), messagesSize, MSG_WAITFORONE, &time);
    }
    if (result < 0) {
        const int error = errno;
        if (IsProcessBug(error)) {
            throw std::system_error(error, std::generic_category(), "recvmmsg");
        }
        // This is normal: nothing has come.
        freePackets.splice(std::move(packets));
        return freePackets;
    }

    _nextRecvMessages = std::clamp(static_cast<std::size_t>(result) * 2, MinRecvMessages, _recvMessages.size());

    const std::size_t bufferSize = GetPacketSize();
    auto packetIterator = packets.begin();
    for (const mmsghdr& message : _recvMessages | std::views::take(result)) {
        const auto flags = static_cast<std::size_t>(message.msg_hdr.msg_flags);
        // The datagram did not fit, so it filled every buffer of the message.
        const bool buffersFull = (flags & static_cast<std::size_t>(MSG_TRUNC)) != 0;
        const bool truncated = buffersFull || (flags & static_cast<std::size_t>(MSG_CTRUNC)) != 0;

        const std::size_t messageSize = message.msg_len;
        const std::size_t datagramSize = GetDatagramSize(message);
        ConnectionAddr srcAddress(*static_cast<sockaddr_storage*>(message.msg_hdr.msg_name));
        srcAddress.SetPort(srcAddress.GetPort() - index);

        // Several short ones: they lie one after another in the buffers.
        const bool joined = !truncated && datagramSize >= HeaderSize && datagramSize < bufferSize && messageSize > datagramSize;
        if (joined) {
            Joined& together = _joined.emplace_back(srcAddress, datagramSize);
            together.data.reserve(messageSize);
            for (const iovec& buffer : std::span(message.msg_hdr.msg_iov, message.msg_hdr.msg_iovlen)) {
                const auto part = std::span(static_cast<const std::byte*>(buffer.iov_base), std::min(buffer.iov_len, messageSize - together.data.size()));
                together.data.insert(together.data.end(), part.begin(), part.end());
            }
        }
        size_t packetNumber = 0;
        if (buffersFull) {
            packetNumber = segments;
        } else if (!joined) {
            packetNumber = (messageSize + bufferSize - 1) / bufferSize;
        }

        // The other program uses a larger --packet-size.
        if (!truncated && datagramSize > bufferSize) {
            LogOtherSize(datagramSize);
        }

        // Otherwise a buffer holds a part of a datagram, or several without a header: the
        // packets get the size 0, so they are not valid.
        // A truncated message is dropped the same way: a part of the data is missing, or
        // (MSG_CTRUNC) maybe the size of the joined datagrams.
        const bool oneDatagramEach = !truncated && (datagramSize == bufferSize || messageSize <= std::min(datagramSize, bufferSize));

        for (size_t i = 0; i < packetNumber; i++) {
            const std::size_t size = oneDatagramEach ? std::min(bufferSize, messageSize - (i * bufferSize)) : 0;
            (*packetIterator)->SetReceivedSize(size);
            // The other program uses a smaller --packet-size (GetDatagram). It would connect,
            // and nothing large would reach it: a client would mount and then hang.
            if (size < bufferSize && (*packetIterator)->IsValid() && BeginsConnection(**packetIterator)) {
                LogOtherSize(size);
                (*packetIterator)->SetReceivedSize(0);
            }
            (*packetIterator)->SetAddr(srcAddress);
            packetIterator++;
        }

        // Move the unused buffers of this message out with one splice instead of
        // a push_back + erase (list node malloc/free) per packet.
        const size_t unusedNumber = segments - packetNumber;
        if (unusedNumber > 0) {
            auto unusedEnd = packetIterator;
            for (size_t i = 0; i < unusedNumber; i++) {
                ++unusedEnd;
            }
            packetIterator = freePackets.splice(packets, packetIterator, unusedEnd);
        }
    }

    // Buffers of messages recvmmsg did not fill (usually most of them: MSG_WAITFORONE
    // returns after the first datagram) go back in one splice as well.
    if (packetIterator != packets.end()) {
        freePackets.splice(packets, packetIterator, packets.end());
    }
    TakeApart(freePackets, packets);

    return freePackets;
}

#endif

} // namespace FastTransport::Protocol
