#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <stop_token>
#include <vector>

#include "ConnectionAddr.hpp"
#include "Handshake.hpp"
#include "HeaderTypes.hpp"

namespace FastTransport::Protocol {

// Someone wants to connect: `peer` is its connection, `instance` the
// FastTransportContext it belongs to, `hello` is genuine if there are keys.
struct IncomingSyn {
    ConnectionAddr address;
    ConnectionID peer;
    std::uint32_t instance;
    Handshake::Message hello {};
} __attribute__((aligned(128)));

// The SYNs that wait for FastTransportContext::Accept. Anyone can send one, so
// they cost little, and there is a limit to their number and age.
// The receiver adds, the threads in Accept take.
class IncomingSyns {
public:
    using clock = std::chrono::steady_clock;

    static constexpr std::size_t MaxCount = 64;
    // The other side repeats its SYN every second (WaitingSynAckState::GetTimeout):
    // one that was not heard for so long has gone.
    static constexpr std::chrono::seconds Lifetime { 5 };

    // If there are too many, the one heard longest ago goes.
    void Add(const IncomingSyn& syn, clock::time_point now);
    // Returns false if it was stopped and nothing waits.
    [[nodiscard]] bool Wait(std::stop_token stop);
    // The one heard latest: a program that is alive repeats its SYN.
    [[nodiscard]] std::optional<IncomingSyn> Take(clock::time_point now);
    [[nodiscard]] std::size_t GetCount() const;

private:
    struct HeardSyn {
        IncomingSyn syn;
        clock::time_point heard;
    } __attribute__((aligned(128)));

    mutable std::mutex _mutex;
    std::condition_variable_any _condition;
    std::vector<HeardSyn> _syns; // from the longest ago to the latest

    // Under _mutex.
    void RemoveExpired(clock::time_point now);
};
} // namespace FastTransport::Protocol
