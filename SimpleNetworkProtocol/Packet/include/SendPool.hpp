#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <stop_token>
#include <utility>

#include "FreePackets.hpp"
#include "IPacket.hpp"
#include "PayloadSize.hpp"

namespace FastTransport::Protocol {

class SharedPackets;

// The free packets of an application for what it sends. They come back when the
// other side has them. Any thread may use it.
class SendPool : public std::enable_shared_from_this<SendPool> {
public:
    [[nodiscard]] IPacket::List TakeAll();
    // Waits until there is a packet, or `giveUp`, and takes all.
    [[nodiscard]] IPacket::List WaitAndTakeAll(const std::stop_token& stop, const std::function<bool()>& giveUp);
    // Waits until there are `least` packets besides `leave` others, and takes up
    // to `most`. Nothing after `patience`.
    [[nodiscard]] IPacket::List Take(const std::stop_token& stop, std::size_t least, std::size_t most, std::size_t leave, std::chrono::milliseconds patience);
    // Those that are shared go to their SharedPackets first. The others are the next to be
    // taken (FreePackets).
    void GiveBack(IPacket::List&& packets);
    // The same for those that were taken and never written to.
    void GiveBackUnused(IPacket::List&& packets) { _packets.GiveBack(std::move(packets)); } // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    [[nodiscard]] std::size_t CountFree() const { return _packets.Count(); }
    // One thread, now and then (FreePackets::ReleaseUnused).
    void ReleaseUnused(std::chrono::steady_clock::time_point now) { _packets.ReleaseUnused(now); }
    // How much each packet carries: known since the pool got its packets, at start.
    [[nodiscard]] std::size_t GetPayloadSize() const noexcept { return _payloadSize.load(std::memory_order_relaxed); }
    // Those that wait look at their `giveUp`.
    void WakeAll() noexcept { _packets.WakeAll(); }

    // `packets` are a message, or will be, with `size` bytes of data at `offset`
    // of the first payload. Others may read the data as long as they hold the
    // result, also after the message was sent.
    [[nodiscard]] std::shared_ptr<SharedPackets> Share(IPacket::List& packets, std::size_t offset, std::size_t size);

private:
    FreePackets _packets;
    std::atomic<std::size_t> _payloadSize { DefaultPayloadSize };
};

} // namespace FastTransport::Protocol
