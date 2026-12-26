#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <fstream>
#include <netinet/in.h>
#include <poll.h>
#include <ratio>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "HeaderTypes.hpp"

namespace FastTransport::Test {

// Stands between a client and a server on loopback: delays their packets, or
// holds them back. The client connects to `proxyPort`; the server sees the
// client there.
class UdpProxy {
public:
    UdpProxy(std::uint16_t proxyPort, std::uint16_t clientPort, std::uint16_t serverPort)
        : _clientPort(clientPort)
        , _serverPort(serverPort)
    {
        for (std::size_t i = 0; i < _sockets.size(); ++i) {
            const int file = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0); // NOLINT(bugprone-signed-bitwise)
            const sockaddr_in address = Loopback(static_cast<std::uint16_t>(proxyPort + i));
            constexpr int BufferSize = 4 * 1024 * 1024;
            setsockopt(file, SOL_SOCKET, SO_RCVBUF, &BufferSize, sizeof(BufferSize));
            if (file < 0 || bind(file, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) { // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
                throw std::runtime_error("UdpProxy: cannot bind the port");
            }
            _sockets.at(i) = file;
        }
        _thread = std::jthread([this](std::stop_token stop) { Run(stop); });
    }
    UdpProxy(const UdpProxy&) = delete;
    UdpProxy(UdpProxy&&) = delete;
    UdpProxy& operator=(const UdpProxy&) = delete;
    UdpProxy& operator=(UdpProxy&&) = delete;
    ~UdpProxy()
    {
        _thread.request_stop();
        _thread.join();
        for (const int file : _sockets) {
            close(file);
        }
    }

    // One way.
    void SetDelay(std::chrono::milliseconds delay) { _delay = delay; }
    // From the client to the server, in bytes per second. What is over it waits.
    void SetRate(std::uint64_t rate) { _rate = rate; }
    // Nothing passes in either direction until Release.
    void Hold() { _held = true; }
    void Release() { _held = false; }
    // While set, what the server sends is lost: it does the requests, and the
    // client does not hear of it.
    void DropAnswers(bool drop) { _dropAnswers = drop; }
    // While set, the server cannot say that it is a new one: only its other
    // packets reach the client.
    void DropSyns(bool drop) { _dropSyns = drop; }
    // While set, the server tells the client another boot ID, as if its system had
    // been started anew.
    void FakeReboot(bool fake) { _fakeReboot = fake; }
    // Forgets what is held.
    void DropHeld() { _dropHeld = true; }

private:
    using Clock = std::chrono::steady_clock;

    struct Datagram {
        Clock::time_point due;
        std::size_t index;
        std::uint16_t port;
        std::vector<std::byte> data;
    } __attribute__((aligned(64)));

    static sockaddr_in Loopback(std::uint16_t port)
    {
        sockaddr_in address {};
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        return address;
    }

    static bool IsSyn(std::span<const std::byte> data)
    {
        Protocol::PacketType type {};
        if (data.size() < sizeof(Protocol::MagicNumber) + sizeof(type)) {
            return false;
        }
        std::memcpy(&type, data.subspan(sizeof(Protocol::MagicNumber)).data(), sizeof(type));
        return type == Protocol::PacketType::Syn;
    }

    static std::string ReadBootId()
    {
        std::string boot;
        std::getline(std::ifstream("/proc/sys/kernel/random/boot_id"), boot);
        return boot;
    }

    // Only the first message of a session has it (MessageType::NotifySession).
    void ChangeBootId(std::span<std::byte> answer) const
    {
        const auto found = std::ranges::search(answer, std::as_bytes(std::span(_bootId)));
        if (!found.empty()) {
            found.front() = std::byte { 'x' };
        }
    }

    void Run(std::stop_token stop)
    {
        std::vector<std::byte> buffer(65536);
        std::array<std::deque<Datagram>, 2> waiting; // from the server, from the client
        Clock::time_point busyUntil;
        while (!stop.stop_requested()) {
            std::array<pollfd, Ports> polled {};
            for (std::size_t i = 0; i < Ports; ++i) {
                polled.at(i) = { .fd = _sockets.at(i), .events = POLLIN, .revents = 0 };
            }
            poll(polled.data(), polled.size(), 1);
            for (std::size_t i = 0; i < Ports; ++i) {
                Receive(i, buffer, waiting, busyUntil);
            }
            const bool drop = _dropHeld.exchange(false);
            for (auto& direction : waiting) {
                if (drop) {
                    direction.clear();
                }
                Deliver(direction);
            }
        }
    }

    // Whether the test loses this answer of the server.
    [[nodiscard]] bool IsDropped(std::span<const std::byte> answer) const
    {
        return _dropAnswers || (_dropSyns && IsSyn(answer));
    }

    // All that came to a port; `busyUntil` is when the client's link is free.
    void Receive(std::size_t index, std::span<std::byte> buffer, std::array<std::deque<Datagram>, 2>& waiting, Clock::time_point& busyUntil)
    {
        sockaddr_in from {};
        socklen_t length = sizeof(from);
        ssize_t received = 0;
        while ((received = recvfrom(_sockets.at(index), buffer.data(), buffer.size(), 0, reinterpret_cast<sockaddr*>(&from), &length)) >= 0) { // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            const bool fromClient = ntohs(from.sin_port) == _clientPort + index;
            const auto data = buffer.first(static_cast<std::size_t>(received));
            if (!fromClient && IsDropped(data)) {
                continue;
            }
            if (!fromClient && _fakeReboot) {
                ChangeBootId(data);
            }
            auto sent = Clock::now();
            if (const auto rate = _rate.load(); fromClient && rate != 0) {
                sent = std::max(sent, busyUntil) + std::chrono::nanoseconds(data.size() * std::nano::den / rate);
                busyUntil = sent;
            }
            waiting.at(fromClient ? 1 : 0).push_back({ .due = sent + _delay.load(), .index = index, .port = static_cast<std::uint16_t>((fromClient ? _serverPort : _clientPort) + index), .data = { data.begin(), data.end() } });
        }
    }

    void Deliver(std::deque<Datagram>& waiting)
    {
        while (!_held && !waiting.empty() && waiting.front().due <= Clock::now()) {
            const auto& datagram = waiting.front();
            const sockaddr_in address = Loopback(datagram.port);
            sendto(_sockets.at(datagram.index), datagram.data.data(), datagram.data.size(), 0, reinterpret_cast<const sockaddr*>(&address), sizeof(address)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            waiting.pop_front();
        }
    }

    // FastTransportContext uses this many ports in a row.
    static constexpr std::size_t Ports = 4;
    std::uint16_t _clientPort;
    std::uint16_t _serverPort;
    std::array<int, Ports> _sockets {};
    std::atomic<std::chrono::milliseconds> _delay { std::chrono::milliseconds(0) };
    std::atomic<std::uint64_t> _rate { 0 };
    std::atomic<bool> _held { false };
    std::atomic<bool> _dropAnswers { false };
    std::atomic<bool> _dropSyns { false };
    std::atomic<bool> _dropHeld { false };
    std::atomic<bool> _fakeReboot { false };
    const std::string _bootId = ReadBootId(); // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::jthread _thread;
};

} // namespace FastTransport::Test
