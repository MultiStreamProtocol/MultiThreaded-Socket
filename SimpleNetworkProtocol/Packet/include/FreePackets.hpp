#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <stop_token>

#include "IPacket.hpp"
#include "MultiList.hpp"
#include "SpinLock.hpp"

namespace FastTransport::Protocol {

// Free packets. Those given back last are the next to be taken: they are likely still in the
// CPU's cache, and as few as possible are in use. What nobody needed for some time gives its
// memory back to the system and is taken last. Any thread may use it.
class FreePackets {
public:
    using Clock = std::chrono::steady_clock;

    // Who needed a packet may soon need it again: to get its memory anew takes time.
    static constexpr std::chrono::minutes Unused { 1 };
    // So much stays in any case, and one call releases no more than that.
    static constexpr std::size_t KeptBytes = 64UL * 1024 * 1024;
    static constexpr std::size_t ReleasedBytes = 4UL * 1024 * 1024;

    void GiveBack(IPacket::List&& packets);
    // At most `count`.
    [[nodiscard]] IPacket::List Take(std::size_t count);
    [[nodiscard]] IPacket::List TakeAll();
    // Waits until there is a packet, or `giveUp`. Returns whether there is one.
    bool Wait(const std::stop_token& stop, const std::function<bool()>& giveUp);
    // Waits until there are `least` packets besides `leave` others, and takes up to `most`.
    // Nothing after `patience`.
    [[nodiscard]] IPacket::List WaitAndTake(const std::stop_token& stop, std::size_t least, std::size_t most, std::size_t leave, std::chrono::milliseconds patience);
    void WakeAll() noexcept { _condition.notify_all(); }
    [[nodiscard]] std::size_t Count() const;

    // One thread, now and then. Takes at most ReleasedBytes of packets out for a moment.
    void ReleaseUnused(Clock::time_point now);

private:
    using Mutex = Thread::SpinLock;

    struct Taken {
        IPacket::List packets;
        IPacket::List released; // need IPacket::ClaimMemory
    } __attribute__((aligned(128)));
    // With _mutex.
    [[nodiscard]] Taken TakeLocked(std::size_t count);
    [[nodiscard]] static IPacket::List Claim(Taken&& taken);

    mutable Mutex _mutex;
    std::condition_variable_any _condition;
    IPacket::List _packets;
    IPacket::List _released; // without memory
    // How many of _packets nobody needed since _since: the last ones of them.
    std::size_t _unused = 0;
    std::size_t _toRelease = 0;
    Clock::time_point _since = Clock::time_point::min();
};

} // namespace FastTransport::Protocol
