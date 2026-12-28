#include "Socket.hpp"
#include "PayloadSize.hpp"

#include <Tracy.hpp>
#include <algorithm>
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
#include <cerrno>
#include <memory>
#include <netinet/in.h>
#include <netinet/udp.h>
#include <ranges>
#include <sys/socket.h>
#include <system_error>

#include "IPacket.hpp"
#include "Logger.hpp"
#include "OutgoingPacket.hpp"

static constexpr size_t ControlMessageSpace { CMSG_SPACE(sizeof(int)) + CMSG_SPACE(sizeof(struct in_pktinfo)) + CMSG_SPACE(sizeof(struct in6_pktinfo)) + CMSG_SPACE(sizeof(uint16_t)) };

#if defined(UDP_MAX_SEGMENTS) and UDP_MAX_SEGMENTS != 64
#error "Unexpected UDP_MAX_SEGMENTS size"
#endif

#endif

namespace FastTransport::Protocol {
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
    uint32_t mode = 1; // 1 to enable non-blocking socket
    ioctl(_socket, FIONBIO, &mode); // NOLINT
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
    _recvIov.resize(MaxRecvMessages * GetMaxSegments());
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

Socket::SendResult Socket::SendMsg(const OutgoingPacket::List& packets, size_t index) const
{
    ZoneScopedN("Socket::SendMsg");
    // The kernel cuts a message into packets of _packetSize. It takes less than 64 KB.
    const std::size_t maxMessagePackets = std::min<std::size_t>(UDPMaxSegments, 65000 / GetPacketSize());

    _sendIov.clear();
    _sendAddresses.clear();
    _sendMessages.clear();
    // The messages point into the first two: they must not move.
    _sendIov.reserve(packets.size());
    _sendAddresses.reserve(packets.size());

    // Packets to one address follow each other: a message is as many as it takes.
    for (const OutgoingPacket& outgoing : packets) {
        const auto& packet = outgoing.GetPacket();
        auto destination = packet->GetDstAddr();
        destination.SetPort(destination.GetPort() + index);

        if (_sendMessages.empty() || _sendMessages.back().msg_hdr.msg_iovlen == maxMessagePackets || !(_sendAddresses.back() == destination)) {
            _sendAddresses.push_back(destination);
            _sendMessages.push_back(mmsghdr {
                .msg_hdr = {
                    .msg_name = const_cast<void*>(static_cast<const void*>(&_sendAddresses.back().GetAddr())), // NOLINT(cppcoreguidelines-pro-type-const-cast)
                    .msg_namelen = sizeof(sockaddr),
                    .msg_iov = _sendIov.data() + _sendIov.size(), // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                },
            });
        }

        _sendIov.push_back({
            .iov_base = packet->GetElement().data(),
            .iov_len = packet->GetElement().size(),
        });
        ++_sendMessages.back().msg_hdr.msg_iovlen;
    }

    SendResult sendResult;
    std::size_t messageIndex = 0;
    while (messageIndex < _sendMessages.size()) {
        ZoneScopedN("sendmmsg");
        const int result = sendmmsg(_socket, &_sendMessages[messageIndex], _sendMessages.size() - messageIndex, /*MSG_CONFIRM*/ 0);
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

    for (const auto& header : _sendMessages) {
        sendResult.bytes += header.msg_len;
    }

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

[[nodiscard]] IPacket::List Socket::RecvMsg(IPacket::List& packets, size_t index) const
{
    ZoneScopedN("Socket::RecvMsg");
    IPacket::List freePackets;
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
        const auto iovSpan = std::span(_recvIov).subspan(i * segments, segments);
        const auto ctrlSpan = std::span(_recvControl).subspan(i * ControlMessageSpace, ControlMessageSpace);
        for (size_t j = 0; j < segments; j++, ++packetIt) {
            iovSpan[j].iov_base = (*packetIt)->GetElement().data();
            iovSpan[j].iov_len = (*packetIt)->GetElement().size();
        }
        _recvMessages[i].msg_hdr = msghdr {
            .msg_name = &_recvAddresses[i],
            .msg_namelen = sizeof(sockaddr),
            .msg_iov = iovSpan.data(),
            .msg_iovlen = segments,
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
        // This is normal: select may report data that is gone by the time of the call.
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

        const size_t packetNumber = buffersFull ? message.msg_hdr.msg_iovlen : (message.msg_len + bufferSize - 1) / bufferSize;

        const std::size_t messageSize = message.msg_len;
        const std::size_t datagramSize = GetDatagramSize(message);

        // Every packet is sent at its full size, so the other program uses another
        // --packet-size. One side could read the packets and not be answered: a client
        // would mount and then hang. So neither side takes them.
        static constexpr auto SmallestPacket = static_cast<std::size_t>(FastTransport::Protocol::GetPacketSize(DefaultPayloadSize));
        const bool otherSize = !truncated && datagramSize != bufferSize && datagramSize >= SmallestPacket;
        // Once: anyone can send such a datagram.
        if (otherSize && !std::exchange(_otherSizeLogged, true)) {
            LOGGER() << "received a packet of " << datagramSize << " bytes, but this side uses " << bufferSize << ": start both programs with the same --packet-size";
        }

        // Otherwise a buffer holds several datagrams, or a part of one. This protocol
        // sends neither: the packets get the size 0, so they are not valid.
        // A truncated message is dropped the same way: a part of the data is missing, or
        // (MSG_CTRUNC) maybe the size of the joined datagrams.
        const bool oneDatagramEach = !truncated && !otherSize && (datagramSize == bufferSize || messageSize <= std::min(datagramSize, bufferSize));

        for (size_t i = 0; i < packetNumber; i++) {
            (*packetIterator)->SetReceivedSize(oneDatagramEach ? std::min(bufferSize, messageSize - (i * bufferSize)) : 0);
            ConnectionAddr srcAddress(*static_cast<sockaddr_storage*>(message.msg_hdr.msg_name));
            srcAddress.SetPort(srcAddress.GetPort() - index);
            (*packetIterator)->SetAddr(srcAddress);
            packetIterator++;
        }

        // Move the unused buffers of this message out with one splice instead of
        // a push_back + erase (list node malloc/free) per packet.
        const size_t unusedNumber = message.msg_hdr.msg_iovlen - packetNumber;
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

    return freePackets;
}

#endif

} // namespace FastTransport::Protocol
