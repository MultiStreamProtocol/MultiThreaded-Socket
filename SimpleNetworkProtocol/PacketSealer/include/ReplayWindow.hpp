#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace FastTransport::Protocol {

// The numbers of the frames that came, so that nobody can send old ones again. They
// may come in another order, but one more than Size behind the latest is refused.
//
// For one thread (ReceivedKeys).
class ReplayWindow {
public:
    // Much more than can be on its way: 2 GB in frames of 8 KB.
    static constexpr std::uint64_t Size = std::uint64_t { 1 } << 18U;

    ReplayWindow();

    // `count` numbers in a row (SealedInfo). False, and none is remembered, if one of
    // them came before or is too old.
    [[nodiscard]] bool Accept(std::uint64_t first, std::uint64_t count);
    // All before this one are refused.
    [[nodiscard]] std::uint64_t GetOldest() const noexcept { return _end > Size ? _end - Size : 0; }

private:
    [[nodiscard]] std::vector<bool>::reference At(std::uint64_t number) { return _seen[static_cast<std::size_t>(number % Size)]; }

    std::vector<bool> _seen;
    // The number after the latest.
    std::uint64_t _end = 0;
};

} // namespace FastTransport::Protocol
