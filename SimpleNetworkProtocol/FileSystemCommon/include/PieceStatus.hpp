#pragma once

namespace FastTransport::FileSystem {
enum class PieceStatus {
    NotFound,
    InFlight,
    InCache,
    OnDisk,
    // Every byte of the block is zero: the client truncated the file below
    // the block and nothing was written to it since. Reads need no fetch.
    Zero,
};

} // namespace FastTransport::FileSystem
