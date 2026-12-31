#pragma once

#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <utility>

namespace FastTransport::TaskQueue {

// Work that several threads do at the same time, whose results have to go on in the
// order it was given out. Each piece gets a place (Reserve). The thread that ends the
// first one also passes on those behind it that have ended. No thread waits for another.
//
// RequestLane does this for the answers to writes, together with much more.
class OrderedLane {
public:
    // Passes a result on. It may use the lane, but must not throw: nobody could tell what
    // became of the results behind it.
    using Release = std::move_only_function<void() noexcept>;

    // The lane has to outlive it.
    class Place {
    public:
        Place(const Place&) = delete;
        Place(Place&& that) noexcept
            : _lane(std::exchange(that._lane, nullptr))
            , _number(that._number)
        {
        }
        Place& operator=(const Place&) = delete;
        Place& operator=(Place&&) = delete;
        // Work that failed has no result, and must not hold up the others.
        ~Place() { Complete({}); }

        // Any thread. `release` is called now or, by another thread, when all places before
        // this one are complete. It may be null. Only the first call counts.
        void Complete(Release release) noexcept
        {
            if (auto* const lane = std::exchange(_lane, nullptr); lane != nullptr) {
                lane->Complete(_number, std::move(release));
            }
        }

    private:
        friend OrderedLane;
        Place(OrderedLane& lane, std::uint64_t number)
            : _lane(&lane)
            , _number(number)
        {
        }

        OrderedLane* _lane;
        std::uint64_t _number;
    };

    // The place behind all others. Any thread, but only one gives an order that means
    // something.
    [[nodiscard]] Place Reserve()
    {
        const std::scoped_lock lock(_mutex);
        _pieces.emplace_back();
        return { *this, _first + _pieces.size() - 1 };
    }

private:
    struct Piece {
        bool isComplete = false;
        Release release;
    } __attribute__((aligned(64)));

    void Complete(std::uint64_t number, Release release) noexcept
    {
        std::unique_lock lock(_mutex);
        auto& piece = _pieces[number - _first];
        piece.release = std::move(release);
        piece.isComplete = true;
        if (_isReleasing) {
            // That thread looks at this piece before it stops.
            return;
        }
        _isReleasing = true;
        while (!_pieces.empty() && _pieces.front().isComplete) {
            auto next = std::move(_pieces.front().release);
            _pieces.pop_front();
            ++_first;
            // Not under the lock: the others only leave their results meanwhile.
            lock.unlock();
            if (next) {
                next();
            }
            lock.lock();
        }
        _isReleasing = false;
    }

    std::mutex _mutex;
    // Under _mutex: those not passed on yet, and the number of the first one.
    std::deque<Piece> _pieces;
    std::uint64_t _first = 0;
    bool _isReleasing = false;
};

} // namespace FastTransport::TaskQueue
