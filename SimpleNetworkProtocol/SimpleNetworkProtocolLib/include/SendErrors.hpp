#pragma once

#include <atomic>
#include <chrono>
#include <mutex>

namespace FastTransport::Protocol {

// Tells when to log that sending fails, so that it is not done per packet.
// Used by all threads that send.
class SendErrors {
public:
    using clock = std::chrono::steady_clock;

    // The errors are over when there was none for so long: one of the ports may
    // be blocked while the others work.
    static constexpr std::chrono::seconds Calm { 5 };

    // True if the errors begin.
    [[nodiscard]] bool OnError(clock::time_point now);
    // True if the errors are over.
    [[nodiscard]] bool OnSent(clock::time_point now);

private:
    std::mutex _mutex;
    std::atomic<bool> _failing { false };
    clock::time_point _lastError;
};
} // namespace FastTransport::Protocol
