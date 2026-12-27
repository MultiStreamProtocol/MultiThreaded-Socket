#pragma once

#ifdef WIN32
#include <Ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#endif
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>

namespace FastTransport::Protocol {

class ConnectionAddr {
public:
    ConnectionAddr()
    {
        std::memset(&_storage, 0, sizeof(_storage));
    };

    explicit ConnectionAddr(const sockaddr_storage& addr)
        : _storage(addr) { };

    // NOTE: when addr is not a numeric IP literal, this constructor performs a
    // synchronous DNS lookup via getaddrinfo and may block. Empty addresses are
    // rejected outright to avoid getaddrinfo("") returning a confusing error.
    // Only IPv4 is supported, because Socket is AF_INET: an IPv6 address is
    // refused here, and a name gives its first IPv4 address.
    ConnectionAddr(std::string_view addr, uint16_t port)
    {
        std::memset(&_storage, 0, sizeof(_storage));
        if (addr.empty()) {
            throw std::runtime_error("ConnectionAddr: empty address");
        }
        const std::string addrStr(addr);
        if (inet_pton(AF_INET, addrStr.c_str(), &(reinterpret_cast<sockaddr_in*>(&_storage))->sin_addr) != 0) { // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            _storage.ss_family = AF_INET;
            SetPort(port);
            return;
        }

        in6_addr ipv6 {};
        if (inet_pton(AF_INET6, addrStr.c_str(), &ipv6) != 0) {
            throw std::runtime_error("ConnectionAddr: IPv6 is not supported, give an IPv4 address: " + addrStr);
        }

        addrinfo hints {};
        hints.ai_family = AF_INET;
        hints.ai_socktype = SOCK_DGRAM;
        addrinfo* result = nullptr;
        const int error = getaddrinfo(addrStr.c_str(), nullptr, &hints, &result);
        if (error != 0) {
            throw std::runtime_error("ConnectionAddr: no IPv4 address for: " + addrStr + " (" + gai_strerror(error) + ")");
        }
        if (result == nullptr) {
            throw std::runtime_error("ConnectionAddr: no IPv4 address for: " + addrStr);
        }
        std::memcpy(&_storage, result->ai_addr, result->ai_addrlen);
        freeaddrinfo(result);
        SetPort(port);
    }

    ConnectionAddr(const ConnectionAddr& that) = default;
    ConnectionAddr& operator=(const ConnectionAddr& that) = default;
    ConnectionAddr(ConnectionAddr&& that) noexcept = default;
    ConnectionAddr& operator=(ConnectionAddr&& that) noexcept = default;
    ~ConnectionAddr() = default;

    struct HashFunction {
        size_t operator()(const ConnectionAddr& key) const // NOLINT(fuchsia-overloaded-operator)
        {
            const sockaddr_storage& storage = key.GetAddr();
            if (storage.ss_family == AF_INET) {
                const auto* addr = reinterpret_cast<const sockaddr_in*>(&storage); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
                auto hash = static_cast<size_t>(addr->sin_addr.s_addr);
                hash ^= static_cast<size_t>(addr->sin_port) << 16U;
                return hash;
            }
            return key.GetPort();
        }
    };

    bool operator==(const ConnectionAddr& that) const // NOLINT(fuchsia-overloaded-operator)
    {
        if (_storage.ss_family != that._storage.ss_family) {
            return false;
        }

        if (_storage.ss_family == AF_INET) {
            const sockaddr_in* addr = (reinterpret_cast<const sockaddr_in*>(&_storage)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            const sockaddr_in* thatAddr = (reinterpret_cast<const sockaddr_in*>(&that._storage)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)

            if (addr->sin_port != thatAddr->sin_port) {
                return false;
            }

            return std::memcmp(&addr->sin_addr, &thatAddr->sin_addr, sizeof(in_addr)) == 0;
        }

        throw std::runtime_error("Not implemented");
    }

    void SetPort(uint16_t port)
    {
        (reinterpret_cast<sockaddr_in*>(&_storage))->sin_port = htons(port); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }

    [[nodiscard]] uint16_t GetPort() const
    {
        return ntohs((reinterpret_cast<const sockaddr_in*>(&_storage))->sin_port); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }

    [[nodiscard]] const sockaddr_storage& GetAddr() const
    {
        return _storage;
    }

private:
    sockaddr_storage _storage {};
};

} // namespace FastTransport::Protocol
