#include "SpeedController.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <random>
#include <utility>
#include <vector>

#include "ConnectionContext.hpp"

namespace {

using namespace std::chrono_literals;
using FastTransport::Protocol::ConnectionContext;
using FastTransport::Protocol::Settings;
using FastTransport::Protocol::SpeedController;
using Clock = SpeedController::clock;

// A link with a speed, a delay and a queue, in simulated time. The sender always
// has something to send.
class Link { // NOLINT(clang-analyzer-optin.performance.Padding)
public:
    struct Properties {
        double speed; // packets per second
        Clock::duration roundTrip;
        std::size_t queue; // packets
        double loss = 0;
        // What the application has to send each BurstTime; 0: always something.
        std::size_t burst = 0;
    } __attribute__((aligned(64)));

    explicit Link(const Properties& properties)
        : _link(properties)
    {
    }

    void Set(const Properties& properties) { _link = properties; }

    // Returns how many packets arrived per second.
    double Run(Clock::duration time)
    {
        const auto end = _now + time;
        const std::size_t before = _arrived;
        _maxQueue = 0;
        _sent = 0;
        _repeated = 0;
        while (_now < end) {
            _now += Step;
            Arrive();
            Repeat();
            Send();
        }
        return static_cast<double>(_arrived - before) / std::chrono::duration<double>(time).count();
    }

    [[nodiscard]] std::size_t GetMaxQueue() const { return _maxQueue; }
    // Of the packets sent in the last Run.
    [[nodiscard]] double GetRepeated() const { return static_cast<double>(_repeated) / static_cast<double>(_sent); }
    SpeedController& GetController() { return _controller; }
    [[nodiscard]] Clock::time_point Now() const { return _now; }
    [[nodiscard]] const std::shared_ptr<ConnectionContext>& GetContext() const { return _context; }

private:
    static constexpr auto Step = 500us;
    static constexpr auto BurstTime = 250ms;

    struct Sent {
        SpeedController::Stamp stamp;
        Clock::time_point sent;
        Clock::time_point acked; // max(): lost
        bool done = false;
    } __attribute__((aligned(64)));

    // The packets are in the order they were sent, and arrive in it.
    void Arrive()
    {
        for (auto& packet : _onWay) {
            if (packet.done || packet.acked == Clock::time_point::max()) {
                continue;
            }
            if (packet.acked > _now) {
                break;
            }
            _controller.OnAck(packet.stamp, packet.sent, _now);
            ++_arrived;
            packet.done = true;
        }
        _controller.OnAcksEnd(_now);
    }

    void Repeat()
    {
        while (!_onWay.empty() && (_onWay.front().done || _controller.CheckLost(_onWay.front().sent, _now))) {
            _toRepeat += _onWay.front().done ? 0 : 1;
            _onWay.pop_front();
        }
        _controller.OnLostEnd();
    }

    void Send()
    {
        std::size_t count = _controller.GetAllowance(_now);
        if (_link.burst != 0) {
            if (_now >= _nextBurst) {
                _nextBurst = _now + BurstTime;
                _toSend = _link.burst;
            }
            count = std::min(count, _toSend + _toRepeat);
            _toSend -= std::min(_toSend, count - std::min(count, _toRepeat));
        }
        const auto stamp = _controller.OnSend(count, _now);
        _sent += count;
        for (std::size_t i = 0; i < count; ++i) {
            Sent packet { .stamp = stamp, .sent = _now, .acked = Clock::time_point::max() };
            if (_toRepeat != 0) {
                --_toRepeat;
                ++_repeated;
                packet.stamp.repeated = true;
            }
            _free = std::max(_free, _now);
            const auto waiting = static_cast<std::size_t>(std::chrono::duration<double>(_free - _now).count() * _link.speed);
            if (waiting < _link.queue && std::uniform_real_distribution<double>(0, 1)(_random) >= _link.loss) {
                _maxQueue = std::max(_maxQueue, waiting);
                _free += std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(1 / _link.speed));
                packet.acked = _free + _link.roundTrip;
            }
            _onWay.push_back(packet);
        }
    }

    Properties _link;
    std::shared_ptr<ConnectionContext> _context = std::make_shared<ConnectionContext>();
    SpeedController _controller { _context, 1 };
    Clock::time_point _now { 1h };
    // When the link has sent all that waits for it.
    Clock::time_point _free;
    std::deque<Sent> _onWay;
    std::mt19937 _random { 3 }; // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed)
    Clock::time_point _nextBurst;
    std::size_t _toSend = 0;
    std::size_t _toRepeat = 0;
    std::size_t _arrived = 0;
    std::size_t _maxQueue = 0;
    std::size_t _sent = 0;
    std::size_t _repeated = 0;
};

// Several senders on one link, each with a controller of its own, in simulated time. They
// always have something to send.
class SharedLink { // NOLINT(clang-analyzer-optin.performance.Padding)
public:
    // The queue is for `queue` round trips.
    SharedLink(double speed, Clock::duration roundTrip, double queue, std::uint32_t seed)
        : _speed(speed)
        , _roundTrip(roundTrip)
        , _queue(queue * std::chrono::duration<double>(roundTrip).count())
        , _random(seed)
    {
    }

    void AddSender()
    {
        auto context = std::make_shared<ConnectionContext>();
        auto controller = std::make_unique<SpeedController>(context, static_cast<std::uint32_t>(_random()));
        _senders.push_back({ .context = std::move(context), .controller = std::move(controller), .onWay = {}, .lost = {} });
    }

    // Returns how many packets of each sender arrived per second.
    std::vector<double> Run(Clock::duration time)
    {
        for (auto& sender : _senders) {
            sender.arrived = 0;
        }
        for (const auto end = _now + time; _now < end;) {
            _now += Step;
            for (auto& sender : _senders) {
                Arrive(sender);
                Send(sender);
            }
        }
        std::vector<double> speeds;
        speeds.reserve(_senders.size());
        for (const auto& sender : _senders) {
            speeds.push_back(static_cast<double>(sender.arrived) / std::chrono::duration<double>(time).count());
        }
        return speeds;
    }

private:
    static constexpr auto Step = 500us;

    struct Sent {
        SpeedController::Stamp stamp;
        Clock::time_point sent;
        Clock::time_point acked;
    } __attribute__((aligned(64)));

    struct Sender { // NOLINT(altera-struct-pack-align,clang-analyzer-optin.performance.Padding)
        std::shared_ptr<ConnectionContext> context;
        std::unique_ptr<SpeedController> controller;
        std::deque<Sent> onWay;
        std::deque<Sent> lost;
        std::size_t arrived = 0;
    };

    void Arrive(Sender& sender) const
    {
        for (auto& onWay = sender.onWay; !onWay.empty() && onWay.front().acked <= _now; onWay.pop_front()) {
            sender.controller->OnAck(onWay.front().stamp, onWay.front().sent, _now);
            ++sender.arrived;
        }
        sender.controller->OnAcksEnd(_now);
        while (!sender.lost.empty() && sender.controller->CheckLost(sender.lost.front().sent, _now)) {
            sender.lost.pop_front();
        }
        sender.controller->OnLostEnd();
    }

    void Send(Sender& sender)
    {
        const std::size_t count = sender.controller->GetAllowance(_now);
        const auto stamp = sender.controller->OnSend(count, _now);
        for (std::size_t i = 0; i < count; ++i) {
            Sent packet { .stamp = stamp, .sent = _now, .acked = {} };
            _free = std::max(_free, _now);
            if (std::chrono::duration<double>(_free - _now).count() >= _queue) {
                sender.lost.push_back(packet);
                continue;
            }
            _free += std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(1 / _speed));
            packet.acked = _free + _roundTrip;
            sender.onWay.push_back(packet);
        }
    }

    double _speed;
    Clock::duration _roundTrip;
    double _queue; // seconds
    std::minstd_rand _random;
    std::vector<Sender> _senders;
    Clock::time_point _now { 1h };
    // When the link has sent all that waits for it.
    Clock::time_point _free;
};

constexpr double Speed = 10000;
constexpr auto RoundTrip = 40ms;
constexpr std::size_t LinkPackets = 400; // Speed * RoundTrip

} // namespace

// It does not pour everything into the queue of the link, where most of it is lost.
TEST(SpeedControllerTest, FillsTheLinkButNotItsQueue)
{
    Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = 100000 });
    link.Run(1s);
    EXPECT_GT(link.Run(5s), 0.9 * Speed);
    EXPECT_LT(link.GetMaxQueue(), LinkPackets);
    EXPECT_EQ(link.GetRepeated(), 0);
    EXPECT_NEAR(static_cast<double>(link.GetController().GetLinkPackets()), static_cast<double>(LinkPackets), 0.1 * LinkPackets);
}

TEST(SpeedControllerTest, FindsTheSpeedFast)
{
    Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = 1000 });
    EXPECT_GT(link.Run(1s), 0.7 * Speed);
}

TEST(SpeedControllerTest, ShortQueue)
{
    Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = LinkPackets / 5 });
    link.Run(2s);
    EXPECT_GT(link.Run(5s), 0.85 * Speed);
    EXPECT_LT(link.GetRepeated(), 0.05);
}

// Losses that do not come from the queue are no reason to slow down.
TEST(SpeedControllerTest, RandomLossDoesNotSlowItDown)
{
    Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = 1000, .loss = 0.01 });
    link.Run(2s);
    EXPECT_GT(link.Run(5s), 0.85 * Speed);
    EXPECT_LT(link.GetRepeated(), 0.02);
}

// A bad radio link: too many for the queue to be the reason, and still not less.
TEST(SpeedControllerTest, ManyRandomLossesDoNotStopIt)
{
    Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = 1000, .loss = 0.05 });
    link.Run(2s);
    EXPECT_GT(link.Run(20s), 0.8 * Speed);
}

// 1 Gbit/s over 100 ms holds 9000 packets. Each of the first rounds loses some, long
// before the link is full.
TEST(SpeedControllerTest, RandomLossDoesNotStopTheStartOnALongLink)
{
    for (const double loss : { 0.02, 0.05 }) {
        Link link({ .speed = 90000, .roundTrip = 100ms, .queue = 9000, .loss = loss });
        link.Run(2s);
        EXPECT_GT(link.Run(3s), 0.8 * 90000) << loss;
        EXPECT_GT(link.Run(10s), 0.85 * 90000) << loss;
    }
}

// The window grew once in a round, by what came in the round before: 1.6 times as much each
// round trip, so that a fast and long link was full 0.4 s later.
TEST(SpeedControllerTest, StartDoublesWithEachRoundTrip)
{
    Link link({ .speed = 1000000, .roundTrip = 100ms, .queue = 100000 });
    link.Run(150ms);
    std::size_t window = link.GetController().GetWindow();
    for (int round = 0; round < 5; ++round) {
        link.Run(100ms);
        const std::size_t next = link.GetController().GetWindow();
        EXPECT_GE(next, window * 19 / 10) << round;
        EXPECT_LE(next, window * 21 / 10) << round;
        window = next;
    }
}

// The queue is full when the second one begins. It got what it had on its way, and that
// followed its own low speed: 15 to 30 % of the link for many seconds.
TEST(SpeedControllerTest, LateOneGetsItsPartOfTheLink)
{
    for (const auto roundTrip : { 50ms, 100ms }) {
        double part = 0;
        constexpr std::uint32_t Runs = 8;
        for (std::uint32_t seed = 1; seed <= Runs; ++seed) {
            SharedLink link(Speed, roundTrip, 1, seed);
            link.AddSender();
            link.Run(3s + (seed * 130ms));
            link.AddSender();
            link.Run(2s);
            const auto speeds = link.Run(4s);
            const double all = speeds.at(0) + speeds.at(1);
            EXPECT_GT(all, 0.97 * Speed);
            part += speeds.at(1) / all / Runs;
        }
        EXPECT_GT(part, 0.26) << roundTrip.count();
        EXPECT_LT(part, 0.6) << roundTrip.count();
    }
}

// The application waits now and then, so the rounds tell less of the link. The start
// ends all the same: at its pace each burst would overflow the queue.
TEST(SpeedControllerTest, StartEndsWhenThereAreBreaks)
{
    Link link({ .speed = 90000, .roundTrip = 100ms, .queue = 4500, .loss = 0.02, .burst = 12000 });
    link.Run(3s);
    EXPECT_GT(link.Run(10s), 0.95 * 48000);
    EXPECT_LT(link.GetRepeated(), 0.03);
}

// Requests for blocks, a few packets each, say nothing about what the link can do. The
// data that comes after them does not begin at their speed.
TEST(SpeedControllerTest, SmallRequestsDoNotEndTheStart)
{
    for (const std::size_t burst : { 40U, 100U, 130U, 200U, 300U, 600U }) {
        Link link({ .speed = 90000, .roundTrip = 100ms, .queue = 9000, .loss = 0.02, .burst = burst });
        link.Run(5s);
        // The answers fill the queue of the way back, where the acks wait too.
        link.Set({ .speed = 90000, .roundTrip = 140ms, .queue = 9000, .loss = 0.02, .burst = burst });
        link.Run(5s);
        link.Set({ .speed = 90000, .roundTrip = 100ms, .queue = 9000, .loss = 0.02 });
        link.Run(2s);
        EXPECT_GT(link.Run(2s), 0.8 * 90000) << burst;
    }
}

// The window stopped at 1166 packets: it did not grow in a round that filled it if the application had nothing to
// send for a moment in the same round, as at the start of a file.
TEST(SpeedControllerTest, StartGoesOnInRoundsWithBreaks)
{
    Link link({ .speed = 90000, .roundTrip = 450ms, .queue = 9000, .burst = 600 });
    link.Run(3600ms);
    EXPECT_GT(link.GetController().GetWindow(), 1500U);
}

// Losses of the queue still count when the link loses packets by itself, too.
TEST(SpeedControllerTest, ShortQueueWithRandomLoss)
{
    for (const double loss : { 0.02, 0.05 }) {
        Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = LinkPackets / 5, .loss = loss });
        link.Run(5s);
        EXPECT_GT(link.Run(10s), 0.8 * Speed) << loss;
        EXPECT_LT(link.GetRepeated(), loss + 0.05) << loss;
    }
}

// The link gets slower and has nearly no queue: what is too much is lost at once.
TEST(SpeedControllerTest, SlowerLinkWithoutAQueue)
{
    Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = LinkPackets / 10, .loss = 0.02 });
    link.Run(5s);
    link.Set({ .speed = Speed / 4, .roundTrip = RoundTrip, .queue = LinkPackets / 40, .loss = 0.02 });
    link.Run(5s);
    EXPECT_GT(link.Run(10s), 0.7 * Speed / 4);
    EXPECT_LT(link.GetRepeated(), 0.12);
}

TEST(SpeedControllerTest, FollowsTheLink)
{
    Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = 2000 });
    link.Run(3s);
    link.Set({ .speed = Speed / 5, .roundTrip = RoundTrip, .queue = 2000 });
    link.Run(8s);
    EXPECT_GT(link.Run(5s), 0.85 * Speed / 5);
    EXPECT_LT(link.GetMaxQueue(), LinkPackets) << "the queue of the faster time is gone";
    link.Set({ .speed = Speed, .roundTrip = RoundTrip, .queue = 2000 });
    link.Run(5s);
    EXPECT_GT(link.Run(5s), 0.85 * Speed);
}

// Every packet is late by the old timeout then, and no ack of a repeated one tells
// the new round trip. The old window is much too small, too.
TEST(SpeedControllerTest, LongerRoundTripIsNotTakenForLoss)
{
    Link link({ .speed = Speed, .roundTrip = 2ms, .queue = 1000 });
    link.Run(2s);
    link.Set({ .speed = Speed, .roundTrip = 300ms, .queue = 10000 });
    link.Run(15s);
    EXPECT_GT(link.Run(10s), 0.8 * Speed);
    EXPECT_LT(link.GetRepeated(), 0.01);
}

// A request after a pause goes at once, and so does the next one: see
// FastTransportProtocolTest.PingPongLatency.
TEST(SpeedControllerTest, SinglePacketsDoNotWait)
{
    SpeedController controller(std::make_shared<ConnectionContext>());
    Clock::time_point now { 1h };
    for (int i = 0; i < 1000; ++i) {
        ASSERT_GT(controller.GetAllowance(now), 0U) << i;
        const auto stamp = controller.OnSend(1, now);
        ASSERT_GT(controller.GetAllowance(now), 0U) << i;
        const auto sent = now;
        now += 200us;
        controller.OnAck(stamp, sent, now);
        controller.OnAcksEnd(now);
    }
    EXPECT_EQ(controller.GetInFlight(), 0U);
}

TEST(SpeedControllerTest, PacketThatWasOvertakenIsLost)
{
    SpeedController controller(std::make_shared<ConnectionContext>());
    const Clock::time_point start { 1h };
    (void)controller.GetAllowance(start);
    (void)controller.OnSend(1, start);
    const auto second = controller.OnSend(1, start + 1ms);
    EXPECT_FALSE(controller.CheckLost(start, start + 21ms)) << "it may be a bit late";
    controller.OnAck(second, start + 1ms, start + 21ms);
    controller.OnAcksEnd(start + 21ms);
    EXPECT_FALSE(controller.CheckLost(start, start + 22ms)) << "it may have been overtaken";
    EXPECT_TRUE(controller.CheckLost(start, start + 30ms)) << "long before the timeout";
    EXPECT_GT(controller.GetTimeout(), 50ms);
    EXPECT_EQ(controller.GetInFlight(), 0U);
}

// A network with a queue for each socket holds some packets back while others pass: up to half of
// all packets went twice, and the copies took the link (c6id.2xlarge and r6idn.4xlarge on AWS).
TEST(SpeedControllerTest, LearnsHowLatePacketsAre)
{
    SpeedController controller(std::make_shared<ConnectionContext>());
    Clock::time_point now { 1h };
    // The queue grows up to 20 ms.
    for (int i = 0; i < 200; ++i) {
        const auto queue = std::min<Clock::duration>(i * 200us, 20ms);
        (void)controller.GetAllowance(now);
        const auto slow = controller.OnSend(1, now);
        const auto fast = controller.OnSend(1, now + 100us);
        controller.OnAck(fast, now + 100us, now + 300us);
        controller.OnAcksEnd(now + 300us);
        ASSERT_FALSE(controller.CheckLost(now, now + 200us + queue)) << "turn " << i;
        controller.OnLate(slow, now, now + 200us + queue);
        controller.OnAck(slow, now, now + 200us + queue);
        controller.OnAcksEnd(now + 200us + queue);
        now += 25ms;
    }
    EXPECT_GT(controller.GetReordering(), 20ms);
    EXPECT_LE(controller.GetReordering(), SpeedController::MaxReordering);

    // Later they come in order, and a lost one is known soon again.
    for (int i = 0; i < 10; ++i) {
        now += SpeedController::ReorderingLifetime + 1ms;
        (void)controller.GetAllowance(now);
        const auto stamp = controller.OnSend(1, now);
        controller.OnAck(stamp, now, now + 200us);
        controller.OnAcksEnd(now + 200us);
    }
    EXPECT_EQ(controller.GetReordering(), SpeedController::MinReordering);
}

// There it only made the repetition of the lost ones later.
TEST(SpeedControllerTest, LatePacketsDoNotCountOverALongWay)
{
    SpeedController controller(std::make_shared<ConnectionContext>());
    const Clock::time_point start { 1h };
    (void)controller.GetAllowance(start);
    const auto slow = controller.OnSend(1, start);
    const auto fast = controller.OnSend(1, start + 1ms);
    controller.OnAck(fast, start + 1ms, start + 51ms);
    controller.OnAcksEnd(start + 51ms);
    controller.OnLate(slow, start, start + 60ms);
    EXPECT_EQ(controller.GetReordering(), SpeedController::MinReordering);
}

// The ack of the first one was taken for a fast answer to the second. Then all that waited in the same
// queue seemed lost too.
TEST(SpeedControllerTest, AckOfARepeatedPacketDoesNotMakeOthersLost)
{
    SpeedController controller(std::make_shared<ConnectionContext>());
    const Clock::time_point start { 1h };
    (void)controller.GetAllowance(start);
    const auto first = controller.OnSend(1, start);
    controller.OnAck(first, start, start + 200us);
    controller.OnAcksEnd(start + 200us);

    // Both wait in a queue for 20 ms. One of them was repeated too early.
    const auto sent = start + 1ms;
    (void)controller.GetAllowance(sent);
    (void)controller.OnSend(2, sent);
    auto repeated = controller.OnSend(1, sent + 19ms);
    repeated.repeated = true;
    controller.OnAck(repeated, sent + 19ms, sent + 20ms);
    controller.OnAcksEnd(sent + 20ms);
    EXPECT_FALSE(controller.CheckLost(sent, sent + 20ms));
}

TEST(SpeedControllerTest, MaxSpeedIsKept)
{
    Link link({ .speed = Speed, .roundTrip = RoundTrip, .queue = 1000 });
    link.GetContext()->SetInt(Settings::MaxSpeed, 100); // per 50 ms
    link.Run(1s);
    EXPECT_NEAR(link.Run(5s), 2000, 200);
}
