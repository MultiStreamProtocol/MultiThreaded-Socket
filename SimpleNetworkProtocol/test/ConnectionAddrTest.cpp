#include "ConnectionAddr.hpp"
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <cstring>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>

namespace FastTransport::Protocol {

namespace {

// The message of the error for this address, empty if the address is accepted.
std::string ErrorFor(const std::string& address)
{
    try {
        const ConnectionAddr addr(address, 1234);
    } catch (const std::runtime_error& error) {
        return error.what();
    }
    return {};
}

} // namespace

TEST(ConnectionAddrTest, LocalhostIsIPv4)
{
    const ConnectionAddr addr("localhost", 1234);

    EXPECT_EQ(addr.GetAddr().ss_family, AF_INET);
    EXPECT_EQ(addr.GetPort(), 1234);
}

TEST(ConnectionAddrTest, IPv6IsRefused)
{
    for (const char* address : { "::1", "::", "fe80::1" }) {
        const std::string error = ErrorFor(address);
        EXPECT_NE(error.find("IPv6 is not supported"), std::string::npos) << address << ": " << error;
        EXPECT_NE(error.find(address), std::string::npos) << address << ": " << error;
    }
}

// inet_pton refuses the scope suffix, so this address reaches getaddrinfo, which
// parses it as a number. This checks the family it is asked for without DNS and
// whatever /etc/hosts says about localhost.
TEST(ConnectionAddrTest, NamesAreResolvedToIPv4Only)
{
    const std::string address = "fe80::1%1";
    const std::string error = ErrorFor(address);

    EXPECT_NE(error.find("no IPv4 address for"), std::string::npos) << error;
    EXPECT_NE(error.find(address), std::string::npos) << error;
}

TEST(ConnectionAddrTest, IPv4LiteralIsKept)
{
    const ConnectionAddr addr("127.0.0.1", 1234);

    sockaddr_in address {};
    std::memcpy(&address, &addr.GetAddr(), sizeof(address));
    EXPECT_EQ(address.sin_family, AF_INET);
    EXPECT_EQ(ntohl(address.sin_addr.s_addr), INADDR_LOOPBACK);
    EXPECT_EQ(addr.GetPort(), 1234);
}

} // namespace FastTransport::Protocol
