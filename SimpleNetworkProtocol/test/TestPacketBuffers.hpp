#pragma once

#include <cstddef>

#include "PacketPools.hpp"

namespace FastTransport::Test {

// Free packet pools handed to each test connection. The same as in
// the programs. Under TSan every packet costs about four times its size.
inline constexpr std::size_t RecvBufferCount = Protocol::PacketPools::DefaultRecv;
inline constexpr std::size_t SendBufferCount = Protocol::PacketPools::DefaultSend;

} // namespace FastTransport::Test
