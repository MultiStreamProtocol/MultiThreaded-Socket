#pragma once

#include <cstddef>
#include <deque>
#include <functional>
#include <stop_token>
#include <utility>

namespace FastTransport::TaskQueue {

// Server, main queue: the requests that keep the order the client sent them in.
// Writes run one after another on a thread of their own, because the disk may
// be slow; the others wait for the writes before them, but the main queue does
// not. Requests that overtake others (MessageReader::Overtakes) do not come here.
class RequestLane {
public:
    using Task = std::move_only_function<void(std::stop_token)>;

    // Runs the task on the main queue: now, or once all before it are done.
    void Run(std::stop_token stop, Task&& task) { Add(stop, { .task = std::move(task), .write = false }); }
    // `start` hands a write to its thread, which then has the main queue call
    // OnWritten.
    void RunWrite(std::stop_token stop, Task&& start) { Add(stop, { .task = std::move(start), .write = true }); }
    void OnWritten(const std::stop_token& stop)
    {
        --_writing;
        while (!_waiting.empty() && CanRun(_waiting.front())) {
            Item item = std::move(_waiting.front());
            _waiting.pop_front();
            Start(stop, item);
        }
    }

private:
    struct Item {
        Task task;
        bool write;
    } __attribute__((aligned(64)));

    void Add(const std::stop_token& stop, Item&& item)
    {
        if (_waiting.empty() && CanRun(item)) {
            Start(stop, item);
        } else {
            _waiting.push_back(std::move(item));
        }
    }
    // The thread of the writes keeps their order.
    [[nodiscard]] bool CanRun(const Item& item) const noexcept { return item.write || _writing == 0; }
    void Start(const std::stop_token& stop, Item& item)
    {
        if (item.write) {
            ++_writing;
        }
        item.task(stop);
    }

    std::deque<Item> _waiting;
    // Handed to the thread and not done.
    std::size_t _writing = 0;
};

} // namespace FastTransport::TaskQueue
