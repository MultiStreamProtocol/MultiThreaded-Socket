#include "SpeedController.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <random>
#include <string_view>

#include "ConnectionContext.hpp"

using namespace std::chrono_literals;

namespace FastTransport::Protocol {

namespace {
    using Seconds = std::chrono::duration<double>;

    // The lowest gain that lets the speed double each round (BBR).
    constexpr double StartupGain = 2.89;
    // Beyond what the link holds, the window has WindowExtra times the root of that: for
    // one with a quarter of the speed of another it is half as much, not a quarter.
    constexpr double WindowExtra = 20;
    constexpr double MinWindowGain = 1.15;
    constexpr double MaxWindowGain = 3;
    // Many lost packets do not make the window smaller than that: they take a part
    // of it until they are found missing, so with less the speed would sink.
    constexpr double LossWindowGain = 1.25;
    // With one the speed sinks if the link loses many packets by itself.
    constexpr std::uint64_t CruiseTurns = 2;
    constexpr double TryGain = 1.25;
    constexpr double EmptyGain = 0.75;
    // Of what the link holds, on its way: the link had its chance to show that it is faster.
    constexpr double TryFull = 1.25;
    // In round trips.
    constexpr double MaxTry = 2;
    constexpr double MaxEmpty = 20;
    constexpr double MinPause = 3;
    constexpr double MaxPause = 6;
    // Of _inflightLimit, except while it tries for more: room for the others.
    constexpr double Headroom = 0.85;
    constexpr double ProbeRttGain = 0.5;
    constexpr int StartupRounds = 3;
    constexpr double StartupFull = 1.5;
    // In one turn of CruiseStep, which sends up to TryGain times the known speed.
    constexpr double StillGrows = 1.15;
    constexpr double ClearGain = 1.25;
    // Startup sends up to twice what the link holds: a full one with a short queue
    // loses about that part of a round, and one with a long queue takes longer.
    constexpr double StartupLost = 0.2;
    constexpr double StartupRttGain = 1.25;
    // Of the packets of one round, more than the link loses anyway.
    constexpr double ManyLost = 0.02;
    constexpr std::uint64_t MinLost = 8;

    // The threads at both ends need this long to pass packets on. A window for the
    // round trip of a fast local link alone would leave the link idle meanwhile.
    constexpr auto ProcessingTime = 2ms;
    constexpr std::size_t MinWindow = 16;
    // One call of sendmsg takes that many.
    constexpr double MaxBatch = 64;
    // The send thread may be late by that much and still catch up.
    constexpr auto MaxLate = 10ms;

    constexpr auto MinRttLifetime = 10s;
    constexpr auto ProbeRttTime = 50ms;
    constexpr auto InitialTimeout = 550ms;
    constexpr auto MaxTimeout = 2s;
    constexpr auto TimeoutMargin = 50ms;
    // Packets go through several sockets and threads and overtake each other.
    // With a longer round trip they are not learned.
    constexpr auto LearnRtt = 10ms;
    // Links lose packets that go one after another together.
    constexpr auto CopyDelay = 2ms;
    // With a shorter round trip a copy saves little.
    constexpr auto CopyRtt = 10ms;
} // namespace

SpeedController::SpeedController(const std::shared_ptr<ConnectionContext>& context)
    : SpeedController(context, std::random_device {}())
{
}

SpeedController::SpeedController(const std::shared_ptr<ConnectionContext>& context, std::uint32_t seed)
    : ConnectionContext::Subscriber(context)
    , _timeout(InitialTimeout)
    , _random(seed)
    , _inflightLimit(std::numeric_limits<double>::infinity())
{
    context->Subscribe(*this);
}

double SpeedController::GetSpeed() const noexcept
{
    return std::ranges::max(_speeds, {}, &TurnSpeed::speed).speed;
}

std::string_view SpeedController::GetPhaseName() const noexcept
{
    switch (_phase) {
    case Phase::Startup:
        return "startup";
    case Phase::Drain:
        return "drain";
    case Phase::Cruise:
        return "cruise";
    case Phase::ProbeRtt:
        break;
    }
    return "probe-rtt";
}

double SpeedController::GetGain() const noexcept
{
    switch (_phase) {
    case Phase::Startup:
        return StartupGain;
    case Phase::Drain:
        return 1 / StartupGain;
    case Phase::Cruise:
        if (_cruiseStep != CruiseStep::Wait) {
            return _cruiseStep == CruiseStep::Try ? TryGain : EmptyGain;
        }
        break;
    case Phase::ProbeRtt:
        break;
    }
    return 1;
}

double SpeedController::GetPace() const
{
    double pace = GetGain() * GetSpeed();
    if (_phase == Phase::Startup) {
        // The few packets of the first requests say nothing about the link.
        pace = _smoothRtt == clock::duration::zero()
            ? std::numeric_limits<double>::infinity()
            : std::max(pace, StartupGain * static_cast<double>(_startupWindow) / Seconds(_smoothRtt).count());
    }
    const double perSecond = 1 / Seconds(SettingsInterval).count();
    return std::clamp(pace, static_cast<double>(_minSpeed) * perSecond, std::max(static_cast<double>(_minSpeed), static_cast<double>(_maxSpeed)) * perSecond);
}

double SpeedController::GetLinkPackets(clock::duration minLatency) const
{
    return _minRtt == clock::duration::max() ? 0 : GetSpeed() * Seconds(std::max(_minRtt, minLatency)).count();
}

double SpeedController::GetWindowGain(double link)
{
    return std::clamp(1 + (WindowExtra / std::sqrt(std::max(link, 1.0))), MinWindowGain, MaxWindowGain);
}

std::size_t SpeedController::GetWindow() const
{
    double window = 0;
    if (_phase == Phase::Startup) {
        window = static_cast<double>(_startupWindow);
    } else if (_phase == Phase::ProbeRtt) {
        window = ProbeRttGain * GetLinkPackets(ProcessingTime);
    } else {
        const double link = GetLinkPackets(ProcessingTime);
        const bool waits = _phase == Phase::Cruise && _cruiseStep == CruiseStep::Wait;
        window = std::min(GetWindowGain(link) * link, std::max(waits ? Headroom * _inflightLimit : _inflightLimit, LossWindowGain * link));
    }
    return std::max(static_cast<std::size_t>(window), MinWindow);
}

std::size_t SpeedController::GetAllowance(clock::time_point now)
{
    const double pace = GetPace();
    const double batch = std::clamp(pace * Seconds(PaceInterval).count(), 1.0, MaxBatch);
    if (pace == std::numeric_limits<double>::infinity()) {
        _tokens = static_cast<double>(InitialWindow);
    } else {
        _tokens = std::min(_tokens + (pace * Seconds(now - _tokensTime).count()), std::max(pace * Seconds(MaxLate).count(), batch));
    }
    _tokensTime = now;

    const std::size_t window = GetWindow();
    const std::size_t open = window > _inFlight ? window - _inFlight : 0;
    _waitsForTime = open != 0 && _tokens < batch;
    _allowance = _waitsForTime ? 0 : std::min(open, static_cast<std::size_t>(_tokens));
    return _allowance;
}

SpeedController::Stamp SpeedController::OnSend(std::size_t count, clock::time_point now)
{
    if (_inFlight == 0) {
        _firstSent = now;
        _deliveredTime = now;
    }
    _inFlight += count;
    _roundInFlight = std::max(_roundInFlight, _inFlight);
    _tokens -= static_cast<double>(count);
    if (count < _allowance) {
        _idleUntil = _delivered + _inFlight;
    }
    return { .delivered = _delivered, .deliveredTime = _deliveredTime, .firstSent = _firstSent, .idle = _idleUntil > _delivered };
}

void SpeedController::OnAck(const Stamp& stamp, clock::time_point sent, clock::time_point now)
{
    _inFlight -= std::min<std::size_t>(_inFlight, 1);
    ++_delivered;
    ++_roundDelivered;
    ++_ackedCount;
    if (!_acked || stamp.delivered > _ackedStamp.delivered || (stamp.delivered == _ackedStamp.delivered && sent > _ackedSent)) {
        _acked = true;
        _ackedStamp = stamp;
        _ackedSent = sent;
    }
    // The ack of a repeated packet that comes sooner than any round trip is for
    // the first one.
    const auto rtt = now - sent;
    if (stamp.repeated && rtt < _minRtt) {
        return;
    }
    // Nobody knows which one of a repeated packet has arrived. If it was the first one, the round trip of
    // the second seems short, and all that wait in a queue of the network would seem lost.
    if (stamp.repeated) {
        return;
    }
    MeasureRtt(rtt, now);
    if (sent > _latestArrived) {
        _latestArrived = sent;
        _latestRtt = rtt;
    }
}

void SpeedController::MeasureRtt(clock::duration rtt, clock::time_point now)
{
    // As in RFC 6298.
    if (_smoothRtt == clock::duration::zero()) {
        _smoothRtt = std::max(rtt, clock::duration(1));
        _rttDeviation = rtt / 2;
    } else {
        _rttDeviation = ((_rttDeviation * 3) + std::chrono::abs(_smoothRtt - rtt)) / 4;
        _smoothRtt = std::max(((_smoothRtt * 7) + rtt) / 8, clock::duration(1));
    }
    _timeout = std::min<clock::duration>(_smoothRtt + (_rttDeviation * 4) + TimeoutMargin, MaxTimeout);
    _timedOut = false;
    _probedRtt = std::min(_probedRtt, rtt);
    if (rtt <= _minRtt) {
        _minRtt = rtt;
        _minRttTime = now;
    }
}

void SpeedController::OnLate(const Stamp& stamp, clock::time_point sent, clock::time_point now)
{
    // Over a longer way a quarter of the round trip is enough, and a lost packet costs more there.
    if (stamp.repeated || sent >= _latestArrived || _minRtt >= LearnRtt) {
        return;
    }
    // It was nearly taken for lost, and the next one may be later still.
    if (const auto needed = now - sent - _latestRtt + MinReordering; needed >= _reordering) {
        _reordering = std::min<clock::duration>(needed, MaxReordering);
        _reorderingTime = now;
    }
}

void SpeedController::OnAcksEnd(clock::time_point now)
{
    if (!_acked) {
        return;
    }
    _acked = false;
    MeasureSpeed(now);
    if (_ackedStamp.delivered >= _roundEnd) {
        EndRound();
        _roundEnd = _delivered;
    }
    if (_phase == Phase::Startup) {
        GrowStartupWindow();
    }
    _ackedCount = 0;
    if (_reordering > MinReordering && now - _reorderingTime > ReorderingLifetime) {
        _reordering = std::max<clock::duration>(_reordering / 2, MinReordering);
        _reorderingTime = now;
    }
    UpdatePhase(now);
}

void SpeedController::MeasureSpeed(clock::time_point now)
{
    // Packets may arrive in a bunch, or leave in one: the slower of the two counts.
    const auto time = std::max(now - _ackedStamp.deliveredTime, _ackedSent - _ackedStamp.firstSent);
    _deliveredTime = now;
    _firstSent = std::max(_firstSent, _ackedSent);
    if (time < _minRtt || time <= clock::duration::zero()) {
        return;
    }
    const double speed = static_cast<double>(_delivered - _ackedStamp.delivered) / Seconds(time).count();
    if (_ackedStamp.idle && speed < GetSpeed()) {
        return;
    }
    const std::uint64_t kept = _phase == Phase::Startup ? SpeedTurns : CruiseTurns;
    for (auto& old : _speeds) {
        if (old.turn + kept <= _turn) {
            old = {};
        }
    }
    auto& best = _speeds.at(_turn % SpeedTurns);
    best = { .turn = _turn, .speed = std::max(best.speed, speed) };
}

bool SpeedController::CheckManyLost()
{
    const auto lost = static_cast<double>(_roundLost);
    const auto all = static_cast<double>(_roundLost + _roundDelivered);
    if (all > 0) {
        _lossRates.at(_round % LossRounds) = lost / all;
    }
    // A full queue loses packets only while too many are sent, and some rounds send
    // less (CruiseStep::Empty). A radio link loses about the same part in each round.
    const double usual = std::ranges::min(_lossRates);
    return _roundLost >= MinLost && lost > (usual + ManyLost) * all;
}

void SpeedController::EndRound()
{
    const bool manyLost = CheckManyLost();
    const auto all = static_cast<double>(_roundLost + _roundDelivered);
    if (_phase == Phase::Startup) {
        const bool faster = GetSpeed() >= _startupSpeed * ClearGain;
        // Tells also in a round with breaks, when the application had no more to send.
        const bool full = !faster && 2 * all > static_cast<double>(_roundWindow)
            && (static_cast<double>(_roundLost) > StartupLost * all
                || Seconds(_smoothRtt) > (StartupRttGain * Seconds(_minRtt)) + Seconds(MinReordering));
        if (faster) {
            _startupSpeed = GetSpeed();
            _roundsWithoutGain = 0;
        } else if (!_ackedStamp.idle && static_cast<double>(_roundInFlight) >= StartupFull * GetLinkPackets(clock::duration::zero())) {
            // With less on its way the speed could not grow, whatever the link can do.
            ++_roundsWithoutGain;
        }
        // Fewer lost packets do not end it: the link may lose them by itself.
        if (_roundsWithoutGain >= StartupRounds || full) {
            _phase = Phase::Drain;
        }
    } else if (_phase == Phase::Cruise && !_ackedStamp.idle && GetSpeed() > StillGrows * _cruiseSpeed) {
        // A full link has no more to give: the start ended too early, e.g. there were
        // only small requests to send then, or the link got faster.
        StartAgain();
    } else if (manyLost) {
        constexpr double Less = 0.85;
        _inflightLimit = Less * static_cast<double>(GetWindow());
    } else if (_phase == Phase::Cruise && _cruiseStep == CruiseStep::Try) {
        _inflightLimit *= ClearGain;
    }
    ++_round;
    if (_phase == Phase::Startup || _phase == Phase::Drain) {
        ++_turn;
    }
    _roundLost = 0;
    _roundDelivered = 0;
    _roundInFlight = _inFlight;
    _roundWindow = _startupWindow;
}

void SpeedController::GrowStartupWindow()
{
    // If it was of use, even if there was nothing to send later in the round.
    const bool used = !_ackedStamp.idle || 2 * _roundInFlight > _startupWindow;
    if (used && static_cast<double>(_startupWindow) < StartupGain * GetLinkPackets(ProcessingTime)) {
        _startupWindow += _ackedCount;
    }
}

void SpeedController::StartAgain()
{
    _startupWindow = std::max(InitialWindow, GetWindow());
    _roundWindow = _startupWindow;
    _startupSpeed = 0;
    _roundsWithoutGain = 0;
    _inflightLimit = std::numeric_limits<double>::infinity();
    _phase = Phase::Startup;
}

void SpeedController::Cruise(clock::time_point now)
{
    _phase = Phase::Cruise;
    _cruiseSpeed = GetSpeed();
    Wait(now);
}

void SpeedController::Wait(clock::time_point now)
{
    _cruiseStep = CruiseStep::Wait;
    _stepStart = now;
    _pause = std::uniform_real_distribution<double>(MinPause, MaxPause)(_random);
}

void SpeedController::UpdateCruise(clock::time_point now)
{
    const double link = GetLinkPackets(ProcessingTime);
    const auto inFlight = static_cast<double>(_inFlight);
    const double roundTrips = Seconds(now - _stepStart) / Seconds(std::max<clock::duration>(_minRtt, ProcessingTime));
    switch (_cruiseStep) {
    case CruiseStep::Try:
        if (roundTrips > MaxTry || (roundTrips > 1 && inFlight >= std::min(TryFull * link, _inflightLimit))) {
            _cruiseStep = CruiseStep::Empty;
            _stepStart = now;
        }
        break;
    case CruiseStep::Empty:
        if (inFlight <= link || roundTrips > MaxEmpty) {
            Wait(now);
        }
        break;
    case CruiseStep::Wait:
        if (roundTrips > _pause) {
            _cruiseStep = CruiseStep::Try;
            _stepStart = now;
            _cruiseSpeed = GetSpeed();
            ++_turn;
        }
        break;
    }
}

void SpeedController::UpdatePhase(clock::time_point now)
{
    if (_phase == Phase::Drain && static_cast<double>(_inFlight) <= GetLinkPackets(ProcessingTime)) {
        Cruise(now);
    }
    if (_phase == Phase::Cruise) {
        UpdateCruise(now);
    }
    if (_phase == Phase::ProbeRtt && now >= _probeEnd) {
        EndProbeRtt(now);
    } else if ((_phase == Phase::Cruise || _phase == Phase::Drain) && now - _minRttTime > MinRttLifetime) {
        // The route may have become longer.
        _phase = Phase::ProbeRtt;
        // What is on its way now still waits in the queue.
        _probeEnd = now + ProbeRttTime + (_smoothRtt * 2);
        _probedRtt = clock::duration::max();
    }
}

void SpeedController::EndProbeRtt(clock::time_point now)
{
    const auto old = _minRtt;
    if (_probedRtt != clock::duration::max()) {
        _minRtt = _probedRtt;
    }
    _minRttTime = now;
    if (_minRtt > std::max<clock::duration>(old, ProcessingTime) * 2) {
        // The window was much too small for this route, and so was the speed.
        StartAgain();
        return;
    }
    Cruise(now);
}

bool SpeedController::CheckLost(clock::time_point sent, clock::time_point now)
{
    const auto age = now - sent;
    // One that left later has arrived (RACK, RFC 8985).
    const bool overtaken = sent < _latestArrived && age > _latestRtt + std::max(_reordering, _smoothRtt / 4);
    // While acks come, a packet is not late: maybe the queue of the link grows.
    const bool late = age > _timeout && now - _deliveredTime > _timeout;
    if (!overtaken && !late) {
        return false;
    }
    _timedOut = _timedOut || !overtaken;
    _inFlight -= std::min<std::size_t>(_inFlight, 1);
    ++_roundLost;
    return true;
}

bool SpeedController::CheckCopy(clock::time_point sent, clock::time_point now)
{
    // All packets after it wait for it, for one more round trip each time it gets lost. Not
    // with many lost: the link is full then, and copies make it worse.
    if (_smoothRtt < CopyRtt || now - sent < CopyDelay || _lossRates.at((_round + LossRounds - 1) % LossRounds) > StartupLost) {
        return false;
    }
    _inFlight -= std::min<std::size_t>(_inFlight, 1);
    return true;
}

void SpeedController::OnLostEnd()
{
    if (_timedOut) {
        // Maybe the round trip is longer now. Repeated packets do not tell it, so
        // without this all packets could be repeated forever.
        _timeout = std::min<clock::duration>(_timeout * 2, MaxTimeout);
        _timedOut = false;
    }
}

void SpeedController::OnSettingsChanged(Settings key, std::size_t value)
{
    if (key == Settings::MinSpeed) {
        _minSpeed = value;
    } else if (key == Settings::MaxSpeed) {
        _maxSpeed = value;
    }
}

} // namespace FastTransport::Protocol
