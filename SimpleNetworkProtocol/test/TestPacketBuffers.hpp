#pragma once

#include <cstddef>

namespace FastTransport::Test {

// Free packet pools handed to each test connection. Production binaries use
// 260k recv / 200k send per side, but tests run under TSan by default
// (ENABLE_TSAN=ON in Debug), where every ~1.7 KB packet costs ~6.7 KB of RSS
// (shadow memory + allocator retention). With production sizes a single
// client/server test peaked at ~6.7 GB. These sizes keep the same tests
// passing with a fraction of the memory.
inline constexpr std::size_t RecvBufferCount = 40000;
inline constexpr std::size_t SendBufferCount = 30000;

} // namespace FastTransport::Test
