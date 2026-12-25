#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <stop_token>
#include <utility>
#include <vector>

namespace FastTransport::TaskQueue {

// Server, main queue: the requests that keep the order the client sent them in.
// Writes run one after another on a thread of their own, because the disk may
// be slow; the others wait for the writes before them, but the main queue does
// not. Requests that overtake others (MessageReader::Overtakes) do not come here.
//
// An fsync takes out what it needs and runs that ahead of its order (Take). The
// client asks for it only if nothing before those requests matters to them. What
// comes after them still waits for them.
class RequestLane {
public:
    enum class Mode : std::uint8_t {
        Ordered,
        // Ahead of its order.
        Early,
        // Not at all: only gives back what it holds.
        Drop,
    };
    using Task = std::move_only_function<void(const std::stop_token&, Mode)>;
    // Main queue: makes the task for the thread of the writes.
    using MakeWrite = std::move_only_function<Task(const std::stop_token&)>;
    struct Request {
        // 0: it is no request of the client's, and waits for everything.
        std::uint64_t id;
        // One of them. The task runs on the main queue.
        Task task;
        MakeWrite write;
    } __attribute__((aligned(128)));
    struct Taken {
        Task task;
        bool isWrite;
    } __attribute__((aligned(64)));

    // `wakeWriter`: has the thread of the writes call RunNextWrite.
    explicit RequestLane(std::function<void()> wakeWriter)
        : _wakeWriter(std::move(wakeWriter))
    {
    }

    // Runs it now, or once all before it are done.
    void Run(const std::stop_token& stop, Request&& request)
    {
        _waiting.push_back(std::move(request));
        Drain(stop);
    }

    // The thread of the writes. Returns what it ran, for OnWritten; nothing if
    // that was taken out.
    std::optional<std::uint64_t> RunNextWrite(const std::stop_token& stop)
    {
        std::uint64_t request = 0;
        Task task;
        {
            const std::scoped_lock lock(_mutex);
            if (_writes.empty()) {
                return std::nullopt;
            }
            request = _writes.front().first;
            task = std::move(_writes.front().second);
            _writes.pop_front();
            _written.push_back(request);
        }
        task(stop, Mode::Ordered);
        return request;
    }
    void OnWritten(const std::stop_token& stop, std::uint64_t request)
    {
        {
            const std::scoped_lock lock(_mutex);
            _written.pop_front();
        }
        --_writing;
        TellWatchers(request);
        Drain(stop);
    }

    // One that came ahead of its order. It waits for the request that needs it,
    // which comes next.
    void Hold(Request&& request)
    {
        const auto requestId = request.id;
        _early.insert(requestId);
        _held.insert_or_assign(requestId, std::move(request));
    }
    // That one is lost with its session.
    void DropHeld(const std::stop_token& stop)
    {
        auto held = std::exchange(_held, {});
        for (auto& [requestId, request] : held) {
            _early.erase(requestId);
            Prepare(stop, request).task(stop, Mode::Drop);
        }
    }
    // Takes a request that has not begun out of the order, to run it now; OnEarly
    // must follow.
    std::optional<Taken> Take(const std::stop_token& stop, std::uint64_t requestId)
    {
        if (const auto held = _held.extract(requestId); !held.empty()) {
            return Prepare(stop, held.mapped());
        }
        {
            const std::scoped_lock lock(_mutex);
            const auto write = std::ranges::find(_writes, requestId, &std::pair<std::uint64_t, Task>::first);
            if (write != _writes.end()) {
                Taken taken { .task = std::move(write->second), .isWrite = true };
                _writes.erase(write);
                --_writing;
                _early.insert(requestId);
                return taken;
            }
        }
        const auto waiting = std::ranges::find(_waiting, requestId, &Request::id);
        if (waiting == _waiting.end()) {
            return std::nullopt;
        }
        Request request = std::move(*waiting);
        _waiting.erase(waiting);
        _early.insert(requestId);
        return Prepare(stop, request);
    }
    // One that was taken out is done.
    void OnEarly(const std::stop_token& stop, std::uint64_t requestId)
    {
        _early.erase(requestId);
        TellWatchers(requestId);
        Drain(stop);
    }
    // Calls `then` when the request is done, if it is being done now; false if not.
    bool Watch(std::uint64_t requestId, std::function<void()> then)
    {
        bool running = _early.contains(requestId);
        if (!running) {
            const std::scoped_lock lock(_mutex);
            running = std::ranges::contains(_written, requestId);
        }
        if (running) {
            _watchers.emplace(requestId, std::move(then));
        }
        return running;
    }

private:
    static Taken Prepare(const std::stop_token& stop, Request& request)
    {
        return request.write ? Taken { .task = request.write(stop), .isWrite = true } : Taken { .task = std::move(request.task), .isWrite = false };
    }
    void Drain(const std::stop_token& stop)
    {
        while (!_waiting.empty() && CanRun(_waiting.front())) {
            Request request = std::move(_waiting.front());
            _waiting.pop_front();
            auto [task, isWrite] = Prepare(stop, request);
            if (!isWrite) {
                task(stop, Mode::Ordered);
                continue;
            }
            ++_writing;
            {
                const std::scoped_lock lock(_mutex);
                _writes.emplace_back(request.id, std::move(task));
            }
            _wakeWriter();
        }
    }
    [[nodiscard]] bool CanRun(const Request& request) const
    {
        if (!_early.empty() && (request.id == 0 || *_early.begin() < request.id)) {
            return false;
        }
        // The thread of the writes keeps their order.
        return static_cast<bool>(request.write) || _writing == 0;
    }
    void TellWatchers(std::uint64_t requestId)
    {
        std::vector<std::function<void()>> watchers;
        const auto [begin, end] = _watchers.equal_range(requestId);
        std::ranges::transform(begin, end, std::back_inserter(watchers), [](auto& watcher) { return std::move(watcher.second); });
        _watchers.erase(begin, end);
        for (const auto& watcher : watchers) {
            watcher();
        }
    }

    std::function<void()> _wakeWriter;
    std::deque<Request> _waiting;
    // Handed to the thread and not done.
    std::size_t _writing = 0;
    std::map<std::uint64_t, Request> _held;
    // Those in _held, and those taken out and not done.
    std::set<std::uint64_t> _early;
    std::multimap<std::uint64_t, std::function<void()>> _watchers;

    std::mutex _mutex;
    // Under _mutex: for the thread, and those it began for which OnWritten has
    // not come yet.
    std::deque<std::pair<std::uint64_t, Task>> _writes;
    std::deque<std::uint64_t> _written;
};

} // namespace FastTransport::TaskQueue
