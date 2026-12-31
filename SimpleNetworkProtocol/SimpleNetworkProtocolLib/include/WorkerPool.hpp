#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <stop_token>
#include <thread>
#include <vector>

namespace FastTransport::Protocol {

// A few threads that do short pieces of work, begun in the order they were given. Any
// thread may use it.
class WorkerPool {
public:
    using Task = std::move_only_function<void() noexcept>;

    explicit WorkerPool(std::size_t threads);
    WorkerPool(const WorkerPool&) = delete;
    WorkerPool(WorkerPool&&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;
    WorkerPool& operator=(WorkerPool&&) = delete;
    // Does all that was given first.
    ~WorkerPool();

    void Run(Task task);

private:
    void Work(const std::stop_token& stop);

    std::mutex _mutex;
    std::condition_variable_any _condition;
    std::deque<Task> _tasks; // under _mutex
    std::vector<std::jthread> _threads;
};

} // namespace FastTransport::Protocol
