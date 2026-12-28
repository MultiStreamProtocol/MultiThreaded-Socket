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
#include <span>
#include <stop_token>
#include <unordered_map>
#include <utility>
#include <vector>

namespace FastTransport::TaskQueue {

// Server, main queue: the requests that keep the order the client sent them in.
// Writes run on threads of their own, because the disk may be slow; the others wait
// for the writes before them, but the main queue does not. Requests that overtake
// others (MessageReader::Overtakes) do not come here.
//
// The writes to one file run one after another on one thread, those to different
// files at the same time. (The kernel lets only one at a time write a file.) The
// client takes the answer to a request as a sign that all before it are done
// (RequestLog::Answered), so the answers go out in the order of the requests.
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
    // Main queue, once all before it but writes are done: which file it writes, 0 if
    // it must not run beside any other write.
    using GetFile = std::move_only_function<std::uint64_t()>;
    using Send = std::move_only_function<void()>;
    struct Request {
        // 0: it is no request of the client's, and waits for everything.
        std::uint64_t id;
        // One of them. The task runs on the main queue.
        Task task;
        MakeWrite write;
        // Of a write.
        GetFile file;
    } __attribute__((aligned(128)));
    struct Taken {
        Task task;
        bool isWrite;
    } __attribute__((aligned(64)));

    // `wakeWriter`: has this one of the `threads` call RunNextWrite. `noteDone`: a
    // write and all requests before it are done; it is not answered yet. Any thread.
    RequestLane(std::size_t threads, std::function<void(std::size_t thread)> wakeWriter, std::function<void(std::uint64_t request)> noteDone)
        : _wakeWriter(std::move(wakeWriter))
        , _noteDone(std::move(noteDone))
        , _load(threads)
        , _writes(threads)
    {
    }

    // Runs it now, or once all before it are done.
    void Run(const std::stop_token& stop, Request&& request)
    {
        _waiting.push_back(std::move(request));
        Drain(stop);
    }

    // One of the threads of the writes. Returns what it ran, for OnWritten; nothing
    // if that was taken out. The task must call Answer.
    std::optional<std::uint64_t> RunNextWrite(const std::stop_token& stop, std::size_t thread)
    {
        std::uint64_t request = 0;
        Task task;
        {
            const std::scoped_lock lock(_mutex);
            auto& writes = _writes.at(thread);
            if (writes.empty()) {
                return std::nullopt;
            }
            request = writes.front().first;
            task = std::move(writes.front().second);
            writes.pop_front();
            _written.push_back(request);
        }
        task(stop, Mode::Ordered);
        return request;
    }
    void OnWritten(const std::stop_token& stop, std::uint64_t request)
    {
        {
            const std::scoped_lock lock(_mutex);
            std::erase(_written, request);
        }
        Forget(request);
        TellWatchers(request);
        Drain(stop);
    }

    // Any thread: a write has ended, `done` if it was not dropped. `send` sends its
    // answer, now or when those before it are done; it may be null, and must not
    // call the lane.
    void Answer(std::uint64_t request, Send send, bool done)
    {
        const std::scoped_lock lock(_answerMutex);
        const auto answer = std::ranges::lower_bound(_answers, request, {}, &PendingAnswer::request);
        if (answer == _answers.end() || answer->request != request) {
            // It was taken out before it was given to a thread.
            if (send) {
                send();
            }
            return;
        }
        answer->hasEnded = true;
        answer->isDone = done;
        answer->send = std::move(send);
        while (!_answers.empty() && _answers.front().hasEnded) {
            auto& next = _answers.front();
            if (next.isDone) {
                _noteDone(next.request);
            }
            if (next.send) {
                next.send();
            }
            _answers.pop_front();
        }
    }
    // Sends the answers to those of `requests` that have ended. Only for requests
    // whose answers tell the client nothing of those before (RequestLog::Hurry).
    void AnswerNow(std::span<const std::uint64_t> requests)
    {
        const std::scoped_lock lock(_answerMutex);
        for (const std::uint64_t request : requests) {
            const auto answer = std::ranges::lower_bound(_answers, request, {}, &PendingAnswer::request);
            if (answer != _answers.end() && answer->request == request && answer->send) {
                std::exchange(answer->send, {})();
            }
        }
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
            for (auto& writes : _writes) {
                const auto write = std::ranges::find(writes, requestId, &std::pair<std::uint64_t, Task>::first);
                if (write != writes.end()) {
                    Taken taken { .task = std::move(write->second), .isWrite = true };
                    writes.erase(write);
                    Forget(requestId);
                    _early.insert(requestId);
                    return taken;
                }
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
    struct PendingAnswer {
        std::uint64_t request;
        bool hasEnded = false;
        bool isDone = false;
        Send send;
    } __attribute__((aligned(64)));
    struct File {
        std::size_t thread;
        // Given to it and not done.
        std::size_t writes = 0;
    } __attribute__((aligned(16)));

    static Taken Prepare(const std::stop_token& stop, Request& request)
    {
        return request.write ? Taken { .task = request.write(stop), .isWrite = true } : Taken { .task = std::move(request.task), .isWrite = false };
    }
    void Drain(const std::stop_token& stop)
    {
        while (!_waiting.empty() && CanRun(_waiting.front())) {
            Request request = std::move(_waiting.front());
            _waiting.pop_front();
            if (!request.write) {
                request.task(stop, Mode::Ordered);
                continue;
            }
            auto task = request.write(stop);
            const auto thread = GiveToThread(request.id, _nextFile);
            {
                const std::scoped_lock lock(_answerMutex);
                _answers.push_back({ .request = request.id, .send = {} });
            }
            {
                const std::scoped_lock lock(_mutex);
                _writes.at(thread).emplace_back(request.id, std::move(task));
            }
            _wakeWriter(thread);
        }
    }
    // Finds out _nextFile, if it is a write.
    [[nodiscard]] bool CanRun(Request& request)
    {
        if (!_early.empty() && (request.id == 0 || *_early.begin() < request.id)) {
            return false;
        }
        if (_writing.empty()) {
            _nextFile = request.write ? request.file() : 0;
            return true;
        }
        if (!request.write || _files.contains(0)) {
            return false;
        }
        _nextFile = request.file();
        return _nextFile != 0;
    }
    // Returns the thread that has the file, or else the one with the fewest writes.
    std::size_t GiveToThread(std::uint64_t request, std::uint64_t file)
    {
        const auto [found, isNew] = _files.try_emplace(file, File { .thread = static_cast<std::size_t>(std::ranges::min_element(_load) - _load.begin()) });
        ++found->second.writes;
        ++_load.at(found->second.thread);
        _writing.emplace(request, file);
        return found->second.thread;
    }
    // It is done, or was taken from the thread.
    void Forget(std::uint64_t request)
    {
        const auto file = _files.find(_writing.extract(request).mapped());
        --_load.at(file->second.thread);
        if (--file->second.writes == 0) {
            _files.erase(file);
        }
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

    std::function<void(std::size_t)> _wakeWriter;
    std::function<void(std::uint64_t)> _noteDone;
    std::deque<Request> _waiting;
    // The writes given to the threads and not done, with their files.
    std::unordered_map<std::uint64_t, std::uint64_t> _writing;
    std::unordered_map<std::uint64_t, File> _files;
    // Of each thread: how many of them it has.
    std::vector<std::size_t> _load;
    // Of the first one that waits (CanRun).
    std::uint64_t _nextFile = 0;
    std::map<std::uint64_t, Request> _held;
    // Those in _held, and those taken out and not done.
    std::set<std::uint64_t> _early;
    std::multimap<std::uint64_t, std::function<void()>> _watchers;

    std::mutex _mutex;
    // Under _mutex: for each thread, and those they began for which OnWritten has
    // not come yet.
    std::vector<std::deque<std::pair<std::uint64_t, Task>>> _writes;
    std::vector<std::uint64_t> _written;

    std::mutex _answerMutex;
    // Under _answerMutex: of the writes given to the threads since the first one that
    // has not ended, in order. Also those taken from the threads again.
    std::deque<PendingAnswer> _answers;
};

} // namespace FastTransport::TaskQueue
