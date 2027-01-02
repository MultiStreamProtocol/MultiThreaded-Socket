#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <random>
#include <string_view>

#include "ConnectionContext.hpp"

namespace FastTransport::Protocol {

// Congestion control. Decides how many packets may go now, and when one counts as
// lost. Used on the send thread only.
//
// Follows the idea of BBR: it measures how fast the other side gets the packets
// and the shortest round trip, and keeps about as much on its way as the link
// holds. Lost packets alone do not slow it down, as a radio link loses some at any
// speed; many more than the link loses anyway limit what is on its way
// (_inflightLimit).
//
// Several of them share a link about evenly. On a full link each gets a part of it by
// what it has on its way, so one that follows its own speed alone stays as fast or as slow
// as it is. Hence three things: a slower one may have relatively more on its way
// (GetWindowGain), each empties its part of the queue after it has tried for more, and each
// soon forgets a speed that it no longer reaches.
class SpeedController : private ConnectionContext::Subscriber {
public:
    using clock = std::chrono::steady_clock;

    // What was known when a packet was sent, to measure the speed with its ack.
    struct Stamp {
        std::uint64_t delivered = 0;
        clock::time_point deliveredTime;
        clock::time_point firstSent;
        // There was not enough to send: it tells less than the link can do.
        bool idle = false;
        // Sent before: nobody knows which one the ack is for.
        bool repeated = false;
    } __attribute__((aligned(32)));

    explicit SpeedController(const std::shared_ptr<ConnectionContext>& context);
    // The seed is for the pauses between the tries. Random without it.
    SpeedController(const std::shared_ptr<ConnectionContext>& context, std::uint32_t seed);
    SpeedController(const SpeedController& that) = delete;
    SpeedController(SpeedController&& that) = delete;
    SpeedController& operator=(const SpeedController& that) = delete;
    SpeedController& operator=(SpeedController&& that) = delete;
    ~SpeedController() override = default;

    // How many packets may be sent now.
    [[nodiscard]] std::size_t GetAllowance(clock::time_point now);
    // GetAllowance gave less than the window allows: ask again after PaceInterval.
    // In the other cases an ack opens the window.
    [[nodiscard]] bool WaitsForTime() const noexcept { return _waitsForTime; }
    static constexpr std::chrono::milliseconds PaceInterval { 1 };
    // `count` packets of the last allowance go; with less than that the application
    // has no more. The stamp is for each of them.
    [[nodiscard]] Stamp OnSend(std::size_t count, clock::time_point now);

    // An ack came for a packet that left at `sent`. Then, for all of them, OnAcksEnd.
    void OnAck(const Stamp& stamp, clock::time_point sent, clock::time_point now);
    void OnAcksEnd(clock::time_point now);
    // Before OnAck, if the other side named this packet among those that came. One that it only counts
    // among all up to some number may have come long before: an ack was lost.
    void OnLate(const Stamp& stamp, clock::time_point sent, clock::time_point now);
    // Whether to send it again; it is no longer on its way then.
    [[nodiscard]] bool CheckLost(clock::time_point sent, clock::time_point now);
    // Whether a packet sent at `sent`, again after it was lost or as one of few, goes once more, though nobody
    // knows yet if it arrived; it is no longer on its way then.
    [[nodiscard]] bool CheckCopy(clock::time_point sent, clock::time_point now);
    // After CheckLost of all packets.
    void OnLostEnd();

    // Packets per second; 0 if not measured yet.
    [[nodiscard]] double GetSpeed() const noexcept;
    [[nodiscard]] std::size_t GetWindow() const;
    [[nodiscard]] std::size_t GetInFlight() const noexcept { return _inFlight; }
    [[nodiscard]] clock::duration GetTimeout() const noexcept { return _timeout; }

    // What the link holds: the speed times the shortest round trip. 0 if not measured yet.
    [[nodiscard]] std::size_t GetLinkPackets() const { return static_cast<std::size_t>(GetLinkPackets(clock::duration::zero())); }

    // The usual round trip and the shortest one; 0 if not measured yet.
    [[nodiscard]] clock::duration GetSmoothRtt() const noexcept { return _smoothRtt; }
    [[nodiscard]] clock::duration GetMinRtt() const noexcept { return _minRtt == clock::duration::max() ? clock::duration::zero() : _minRtt; }
    // By how much packets may overtake each other.
    [[nodiscard]] clock::duration GetReordering() const noexcept { return _reordering; }
    // For the log.
    [[nodiscard]] std::string_view GetPhaseName() const noexcept;

    static constexpr std::size_t InitialWindow = 128;
    static constexpr std::chrono::milliseconds MinReordering { 5 };
    static constexpr std::chrono::milliseconds MaxReordering { 50 };
    // Half of it is forgotten when packets were not so late for that long.
    static constexpr std::chrono::seconds ReorderingLifetime { 1 };

private:
    enum class Phase : std::uint8_t {
        // The speed doubles each round trip until it does not help.
        Startup,
        // The queue this has made gets empty.
        Drain,
        // Tries a bit more now and then.
        Cruise,
        // Lets the queue run empty, to see the real round trip.
        ProbeRtt,
    };

    enum class CruiseStep : std::uint8_t {
        // Sends more than the known speed: the link may have more to give.
        Try,
        // Sends less until the queue this has made is empty.
        Empty,
        // For a random time, so that connections do not try together.
        Wait,
    };

    void OnSettingsChanged(Settings key, std::size_t value) override;
    void MeasureRtt(clock::duration rtt, clock::time_point now);
    void MeasureSpeed(clock::time_point now);
    void EndRound();
    // By each packet that came: so it doubles with each round trip. Once in a round would be
    // by those of the round before only, as their acks are what has come when it ends.
    void GrowStartupWindow();
    // Whether the round lost more than the link loses at any speed.
    [[nodiscard]] bool CheckManyLost();
    void StartAgain();
    void Cruise(clock::time_point now);
    void UpdateCruise(clock::time_point now);
    void Wait(clock::time_point now);
    void UpdatePhase(clock::time_point now);
    void EndProbeRtt(clock::time_point now);
    [[nodiscard]] double GetGain() const noexcept;
    [[nodiscard]] double GetPace() const;
    // The window for a link that holds `link` packets, as a multiple of them.
    [[nodiscard]] static double GetWindowGain(double link);
    // What the link holds at the measured speed.
    [[nodiscard]] double GetLinkPackets(clock::duration minLatency) const;

    Phase _phase = Phase::Startup;
    std::size_t _inFlight = 0;
    std::uint64_t _delivered = 0;
    clock::time_point _deliveredTime;
    clock::time_point _firstSent;
    // The packets up to this one were sent with nothing waiting behind them.
    std::uint64_t _idleUntil = 0;

    // A round ends with the ack of a packet sent after it began.
    std::uint64_t _round = 0;
    std::uint64_t _roundEnd = 0;
    std::uint64_t _roundDelivered = 0;
    std::uint64_t _roundLost = 0;
    // The most that was on its way.
    std::size_t _roundInFlight = 0;
    // _startupWindow when it began.
    std::size_t _roundWindow = InitialWindow;

    // The best speed of each of the last turns. A turn is a round at the start, and later
    // the time from one CruiseStep::Try to the next: only the speeds of the last CruiseTurns
    // count then.
    static constexpr std::size_t SpeedTurns = 10;
    struct TurnSpeed {
        std::uint64_t turn = 0;
        double speed = 0;
    } __attribute__((aligned(16)));
    std::array<TurnSpeed, SpeedTurns> _speeds {};
    std::uint64_t _turn = 0;

    // The lost part of each of the last rounds. About as many as a turn of CruiseStep
    // has, so that one that sent less is among them.
    static constexpr std::size_t LossRounds = 10;
    std::array<double, LossRounds> _lossRates {};

    // The newest acked packet since OnAcksEnd.
    bool _acked = false;
    std::size_t _ackedCount = 0;
    Stamp _ackedStamp;
    clock::time_point _ackedSent;
    // The latest departure that is known to have arrived, and its round trip.
    clock::time_point _latestArrived;
    clock::duration _latestRtt {};

    clock::duration _smoothRtt {};
    clock::duration _rttDeviation {};
    clock::duration _minRtt = clock::duration::max();
    clock::time_point _minRttTime;
    // The shortest since the last ProbeRtt began.
    clock::duration _probedRtt = clock::duration::max();
    clock::duration _timeout;
    // Packets go through several sockets and threads and overtake each other. Much more where the
    // network has a queue for each socket: one is empty while another holds back its packets.
    clock::duration _reordering = MinReordering;
    clock::time_point _reorderingTime;
    // Packets were lost for `_timeout`, and nothing new arrived since.
    bool _timedOut = false;

    // Startup: rounds without a clear gain, and the speed they are compared with.
    int _roundsWithoutGain = 0;
    double _startupSpeed = 0;
    std::size_t _startupWindow = InitialWindow;
    CruiseStep _cruiseStep = CruiseStep::Wait;
    // At the beginning of this turn of the steps.
    double _cruiseSpeed = 0;
    clock::time_point _stepStart;
    // Of CruiseStep::Wait, in round trips.
    double _pause = 0;
    std::minstd_rand _random;
    clock::time_point _probeEnd;
    double _inflightLimit;

    double _tokens = InitialWindow;
    clock::time_point _tokensTime;
    std::size_t _allowance = 0;
    bool _waitsForTime = false;

    // Packets per SettingsInterval.
    static constexpr std::chrono::milliseconds SettingsInterval { 50 };
    std::atomic<std::size_t> _minSpeed { 0 };
    std::atomic<std::size_t> _maxSpeed { 0 };
};

} // namespace FastTransport::Protocol
