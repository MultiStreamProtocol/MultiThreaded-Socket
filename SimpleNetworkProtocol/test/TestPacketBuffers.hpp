#pragma once

#include <cstddef>

#include "PacketPools.hpp"
#include "PayloadSize.hpp"
#include "TestPacketSize.hpp"

namespace FastTransport::Test {

// Free packet pools handed to each test connection. The same as in
// the programs. Under TSan every packet costs about four times its size.
inline std::size_t RecvBufferCount() { return Protocol::ScalePackets(Protocol::PacketPools::DefaultRecv, PayloadSize()); }
inline std::size_t SendBufferCount() { return Protocol::ScalePackets(Protocol::PacketPools::DefaultSend, PayloadSize()); }

} // namespace FastTransport::Test
