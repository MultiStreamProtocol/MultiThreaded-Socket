#pragma once

#ifdef WIN32
#include <WS2tcpip.h>
#include <WinSock2.h>

#define SOCK_CLOEXEC (0)
#else
#include <netinet/in.h>
#include <sys/ioctl.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#define INVALID_SOCKET (-1)
#define SOCKET_ERROR (-1) // NOLINT(modernize-macro-to-enum, cppcoreguidelines-macro-to-enum)
#endif

#ifdef __APPLE__
#include <fcntl.h>
#endif

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>

#include "ConnectionAddr.hpp"
#include "IPacket.hpp"
#ifdef __linux__
#include "OutgoingPacket.hpp"
#include <deque>
#include <sys/uio.h> // NOLINT(llvm-include-order)
#include <vector>
#endif

namespace FastTransport::Protocol {

// What is sent of a packet: the header and the payload. A packet that begins a connection
// is sent at its full size, so that the other side sees which size this one uses, and that
// such datagrams arrive.
struct Datagram {
    std::span<const std::byte> header;
    std::span<const std::byte> payload;
} __attribute__((aligned(32)));
[[nodiscard]] Datagram GetDatagram(IPacket& packet);

class Socket {
public:
    static constexpr size_t UDPMaxSegments = 64;
    static constexpr int DefaultBufferSize = 10 * 1024 * 1024;

    // packetSize: bytes of a full datagram, the header included.
    // bufferSize: bytes to ask the kernel for, in each direction.
    Socket(const ConnectionAddr& address, int packetSize, int bufferSize)
        : _address(address)
        , _packetSize(packetSize)
        , _bufferSize(bufferSize)
    {
    }

    ~Socket()
    {
#ifdef WIN32
        closesocket(_socket);
#else
        close(_socket);
#endif
    }

    Socket(const Socket&) = delete;
    Socket(Socket&&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket& operator=(Socket&&) = delete;

    void Init();

#ifdef __linux__
    // What to log if the kernel gave the socket smaller buffers than asked for. After Init.
    [[nodiscard]] std::optional<std::string> GetBufferWarning() const;
    // How many received packets the kernel dropped since Init, mostly because the receive
    // buffer was full. Datagrams it had joined may count as one. Any thread, after Init.
    [[nodiscard]] std::uint32_t GetDroppedPackets() const;
#endif

    [[nodiscard]] std::size_t GetPacketSize() const { return static_cast<std::size_t>(_packetSize); }
    // The kernel joins datagrams up to 64 KB: how many packets a message may fill.
    [[nodiscard]] std::size_t GetMaxSegments() const { return std::min(UDPMaxSegments, (MaxDatagram / GetPacketSize()) + 1); }

    [[nodiscard]] int SendTo(std::span<const std::byte> buffer, const ConnectionAddr& addr) const;
#ifdef __linux__
    struct SendResult {
        std::uint32_t bytes = 0;
        int error = 0; // errno of the first message that was not sent, 0 if all were
    } __attribute__((aligned(8)));

    // Of SendMsg. They keep their memory for the next call.
    struct SendBuffers {
        std::vector<iovec> iov;
        std::vector<ConnectionAddr> addresses;
        std::vector<mmsghdr> messages;
    } __attribute__((aligned(128)));

    // Any thread, each with buffers of its own.
    // A message the network refuses is skipped, the others are still sent.
    [[nodiscard]] SendResult SendMsg(const OutgoingPacket::List& packets, size_t index, SendBuffers& buffers) const;
    [[nodiscard]] SendResult SendMsg(const OutgoingPacket::List& packets, size_t index) const
    {
        SendBuffers buffers;
        return SendMsg(packets, index, buffers);
    }
#endif

    [[nodiscard]] int RecvFrom(std::span<std::byte> buffer, ConnectionAddr& connectionAddr) const;
#ifdef __linux__
    // Only the socket's read thread: it uses the buffers below.
    // Leaves the filled packets in `packets`, each with its received size, and
    // returns the others. It drops nothing: IsValid tells which ones are bad.
    // After an error that may pass it returns all packets and leaves none in `packets`.
    // Datagrams for which there are not enough packets are given by the next call.
    // It waits for the first one, up to ReceivePatience: to ask with WaitRead before costs a call more.
    // It throws only for a bug in the process.
    [[nodiscard]] IPacket::List RecvMsg(IPacket::List& packets, size_t index) const;
    static constexpr std::chrono::milliseconds ReceivePatience { 100 };
#endif

    // Also false if a signal ended the wait: the caller asks again.
    [[nodiscard]] bool WaitRead() const
    {
#ifdef __linux__
        if (!_joined.empty()) {
            return true;
        }
#endif
        fd_set ReadSet {};
        FD_ZERO(&ReadSet); // NOLINT
        FD_SET(_socket, &ReadSet); // NOLINT

        struct timeval timeout {
            .tv_sec = 0,
            .tv_usec = 100000,
        };

        const int result = select(_socket + 1, &ReadSet, nullptr, nullptr, &timeout);

        if (result == SOCKET_ERROR) {
            if (errno == EINTR) {
                return false;
            }
            throw std::runtime_error("Socket: failed to select read");
        }

        if (result == 0) {
            return false;
        }

        return true;
    }

    // Also false if a signal ended the wait, as WaitRead.
    [[nodiscard]] bool WaitWrite() const { return WaitWrite(std::chrono::milliseconds(100)); }
    // Less than a second.
    [[nodiscard]] bool WaitWrite(std::chrono::microseconds patience) const
    {
        fd_set WriteSet {};
        FD_ZERO(&WriteSet); // NOLINT
        FD_SET(_socket, &WriteSet); // NOLINT

        struct timeval timeout {
            .tv_sec = 0,
            .tv_usec = patience.count(),
        };

        const int result = select(_socket + 1, nullptr, &WriteSet, nullptr, &timeout);

        if (result == SOCKET_ERROR) {
            if (errno == EINTR) {
                return false;
            }
            throw std::runtime_error("Socket: failed to select write");
        }

        if (result == 0) {
            return false;
        }

        return true;
    }

private:
#ifdef WIN32
    SOCKET _socket { INVALID_SOCKET };
#else
    int _socket { INVALID_SOCKET };
#endif
    static constexpr std::size_t MaxDatagram = 65535;

#ifdef __linux__
    // Several short datagrams that the kernel put into one message (UDP_GRO).
    struct Joined {
        ConnectionAddr source;
        std::size_t datagramSize; // the last one may be shorter
        std::vector<std::byte> data;
        std::size_t taken = 0;
    } __attribute__((aligned(128)));

    // Copies those of _joined into packets of `free`, and puts these into `filled`.
    void TakeApart(IPacket::List& free, IPacket::List& filled) const;
    void LogOtherSize(std::size_t size) const;
#endif

    ConnectionAddr _address;
    int _packetSize;
    int _bufferSize;

#ifdef __linux__
    mutable std::vector<iovec> _recvIov;
    mutable std::vector<char> _recvControl;
    mutable std::vector<sockaddr_storage> _recvAddresses;
    mutable std::vector<mmsghdr> _recvMessages;
    // In the order they came. Never more than one call receives: the next one gives these first.
    mutable std::deque<Joined> _joined;
    // How many messages the next RecvMsg makes room for.
    static constexpr std::size_t MinRecvMessages = 2;
    mutable std::size_t _nextRecvMessages { MinRecvMessages };
    mutable bool _otherSizeLogged = false;
#endif
};

} // namespace FastTransport::Protocol
