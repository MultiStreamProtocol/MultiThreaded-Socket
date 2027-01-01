#pragma once

#include <cstdlib>
#include <memory>
#include <sstream>
#include <stop_token>
#include <string>
#include <utility>

#include "IConnection.hpp"
#include "KeyRing.hpp"
#include "SealedConnection.hpp"
#include "TestPacketBuffers.hpp"
#include "TestPacketSize.hpp"

namespace FastTransport::Test {

inline std::shared_ptr<const Protocol::KeyRing> MakeKeys(char digit)
{
    std::istringstream text(std::string("1 ").append(64, digit));
    return std::make_shared<const Protocol::KeyRing>(Protocol::KeyRing::Parse(text));
}

// With SNP_TEST_KEYS set, the tests with a mount encrypt everything, as the programs do
// with --key-file. CI does not set it, but they must pass with it too. Null without it.
inline std::shared_ptr<const Protocol::KeyRing> GetTestKeys()
{
    static const auto Keys = std::getenv("SNP_TEST_KEYS") == nullptr ? nullptr : MakeKeys('a'); // NOLINT(concurrency-mt-unsafe): nothing changes it
    return Keys;
}

inline void GivePackets(Protocol::IConnection& connection)
{
    connection.AddFreeRecvPackets(CreateBuffers(RecvBufferCount()));
    connection.AddFreeSendPackets(CreateBuffers(SendBufferCount()));
}

// Gives the connection of a FastTransportContext with GetTestKeys its packets. Null if it
// was stopped before the other side was there, or is null.
inline Protocol::IConnection::Ptr Equip(Protocol::IConnection::Ptr connection, Protocol::SealedConnection::Side side, const std::stop_token& stop)
{
    if (connection == nullptr) {
        return nullptr;
    }
    GivePackets(*connection);
    if (GetTestKeys() == nullptr) {
        return connection;
    }
    const auto sealed = std::make_shared<Protocol::SealedConnection>(std::move(connection), side, Protocol::SealedConnection::SealOn::Workers, Protocol::Compression::Always);
    GivePackets(*sealed);
    return sealed->Begin(stop) ? sealed : nullptr;
}

} // namespace FastTransport::Test
