#pragma once

#include <chrono>
#include <condition_variable>
#include <stop_token>

#include "SpinLock.hpp"

namespace FastTransport::Protocol {

// What the send thread waits for. Packets to send wake it at once. Acknowledgements do so only
// if it has not sent any for AckInterval: one tells of all packets that came meanwhile, and each
// wakes threads on both sides.
class SendSignal {
public:
    using clock = std::chrono::steady_clock;

    // Small against the round trip of a network. Requests and data do not wait for it.
    static constexpr std::chrono::microseconds AckInterval { 200 };

    SendSignal() = default;
    explicit SendSignal(clock::duration ackInterval)
        : _ackInterval(ackInterval)
    {
    }

    // Any thread.
    void Notify();
    void NotifyAck();
    // The send thread, which then sends all there is, acknowledgements too. False if it was not
    // woken for so long.
    bool Wait(std::stop_token stop, clock::duration patience);

private:
    using Mutex = Thread::SpinLock;
    Mutex _mutex;
    std::condition_variable_any _condition;
    clock::duration _ackInterval = AckInterval;

    // Under _mutex. The first step needs no reason.
    bool _ready = true;
    bool _ackReady = false;
    // The thread waits for the end of the interval: an acknowledgement need not wake it.
    bool _waitsForInterval = false;
    // Of the last acknowledgement. Before the first one: long ago.
    clock::time_point _ackTime = clock::time_point::min();
};

} // namespace FastTransport::Protocol
