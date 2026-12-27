#include "Socket.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <functional>
#include <numeric>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

#ifdef __linux__
#include <cassert>
#include <cerrno>
#include <memory>
#include <netinet/in.h>
#include <netinet/udp.h>
#include <ranges>
#include <sys/socket.h>
#include <system_error>
#include <unordered_map>

#include "IPacket.hpp"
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

    const int bufferSize = 10 * 1024 * 1024;
    int result = setsockopt(_socket, SOL_SOCKET, SO_RCVBUF, reinterpret_cast<const char*>(&bufferSize), sizeof(bufferSize)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    if (result != 0) {
        throw std::runtime_error("Socket: failed to set SO_RCVBUF");
    }

    result = setsockopt(_socket, SOL_SOCKET, SO_SNDBUF, reinterpret_cast<const char*>(&bufferSize), sizeof(bufferSize)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    if (result != 0) {
        throw std::runtime_error("Socket: failed to set SO_SNDBUF");
    }

#ifdef __linux__
    result = setsockopt(_socket, SOL_UDP, UDP_SEGMENT, &GsoSize, sizeof(GsoSize));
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

    constexpr size_t MaxRecvMessages = UDPMaxSegments;
    _recvIov.resize(MaxRecvMessages * UDPMaxSegments);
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
    // Any other error of sendmmsg may come from the network and pass.
    bool IsProcessBug(int error)
    {
        return error == EBADF || error == ENOTSOCK || error == EFAULT;
    }
} // namespace

Socket::SendResult Socket::SendMsg(const OutgoingPacket::List& packets, size_t index) const
{
    ZoneScopedN("Socket::SendMsg");
    std::unordered_map<ConnectionAddr, std::vector<std::reference_wrapper<const IPacket::Ptr>>, ConnectionAddr::HashFunction> packetsByAddress;
    for (const OutgoingPacket& outgoing : packets) {
        auto destination = outgoing.GetPacket()->GetDstAddr();
        destination.SetPort(destination.GetPort() + index);
        packetsByAddress[destination].emplace_back(outgoing.GetPacket());
    }

    std::vector<mmsghdr> headers;
    headers.reserve(packetsByAddress.size());

    struct IoCtrl {
        std::vector<char> ctrls;
        std::vector<iovec> iov;
    } __attribute__((aligned(64)));

    std::vector<IoCtrl> ioCtrls(packetsByAddress.size());

    size_t ioCtrlIndex = 0;
    for (auto& [address, addrPackets] : packetsByAddress) {
        auto& ioctrl = ioCtrls[ioCtrlIndex++];
        std::vector<iovec>& iov = ioctrl.iov;
        std::vector<char>& ctrl = ioctrl.ctrls;
        iov.resize(addrPackets.size());
        ctrl.resize(addrPackets.size());

        auto iovBegin = iov.begin();
        auto ctrlBegin = ctrl.begin();
        const auto packetChunks = addrPackets | std::views::chunk(std::min<size_t>(UDPMaxSegments, 65000 / GsoSize));
        for (const auto& packetChunk : packetChunks) {
            const size_t packetChunkSize = packetChunk.size();
            std::ranges::transform(packetChunk, iovBegin, [](const IPacket::Ptr& packet) {
                const iovec iovec {
                    .iov_base = packet->GetElement().data(),
                    .iov_len = packet->GetElement().size(),
                };
                return iovec;
            });

            const struct msghdr message = {
                .msg_name = const_cast<void*>(static_cast<const void*>(&address.GetAddr())), // NOLINT(cppcoreguidelines-pro-type-const-cast)
                .msg_namelen = sizeof(sockaddr),
                .msg_iov = std::addressof(*iovBegin),
                .msg_iovlen = packetChunkSize,
                .msg_control = std::addressof(*ctrlBegin),
                .msg_controllen = 0,
            };

            iovBegin += static_cast<std::ptrdiff_t>(packetChunkSize);
            ctrlBegin += static_cast<std::ptrdiff_t>(packetChunkSize);
            headers.push_back(mmsghdr { .msg_hdr = message });
        }
    }

    SendResult sendResult;
    std::size_t messageIndex = 0;
    while (messageIndex < headers.size()) {
        ZoneScopedN("sendmmsg");
        const int result = sendmmsg(_socket, &headers[messageIndex], headers.size() - messageIndex, /*MSG_CONFIRM*/ 0);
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

    for (const auto& header : headers) {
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
    const size_t messagesSize = std::min(packets.size() / UDPMaxSegments, _recvMessages.size());

    if (messagesSize == 0) {
        freePackets.splice(std::move(packets));
        return freePackets;
    }

    auto packetIt = packets.begin();
    for (size_t i = 0; i < messagesSize; i++) {
        const auto iovSpan = std::span(_recvIov).subspan(i * UDPMaxSegments, UDPMaxSegments);
        const auto ctrlSpan = std::span(_recvControl).subspan(i * ControlMessageSpace, ControlMessageSpace);
        for (size_t j = 0; j < UDPMaxSegments; j++, ++packetIt) {
            iovSpan[j].iov_base = (*packetIt)->GetElement().data();
            iovSpan[j].iov_len = (*packetIt)->GetElement().size();
        }
        _recvMessages[i].msg_hdr = msghdr {
            .msg_name = &_recvAddresses[i],
            .msg_namelen = sizeof(sockaddr),
            .msg_iov = iovSpan.data(),
            .msg_iovlen = UDPMaxSegments,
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
        assert(false);
        freePackets.splice(std::move(packets));
        return freePackets;
    }

    auto packetIterator = packets.begin();
    for (const mmsghdr& message : _recvMessages | std::views::take(result)) {
        if (((static_cast<std::size_t>(message.msg_hdr.msg_flags)) & (static_cast<std::size_t>(MSG_CTRUNC) | MSG_TRUNC)) != 0) {
            throw std::runtime_error("Not implemented");
        }

        const size_t packetNumber = (message.msg_len + GsoSize - 1) / GsoSize;

        for (size_t i = 0; i < packetNumber; i++) {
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
            freePackets.splice(packets, packetIterator, unusedEnd);
            packetIterator = unusedEnd;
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
