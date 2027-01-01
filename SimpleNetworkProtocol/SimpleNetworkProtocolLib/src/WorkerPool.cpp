#include "WorkerPool.hpp"

#include <cstddef>
#include <mutex>
#include <stop_token>
#include <utility>

#include "ThreadName.hpp"

namespace FastTransport::Protocol {

WorkerPool::WorkerPool(std::size_t threads)
{
    _threads.reserve(threads);
    for (std::size_t i = 0; i < threads; ++i) {
        _threads.emplace_back([this](const std::stop_token& stop) { Work(stop); });
    }
}

WorkerPool::~WorkerPool()
{
    for (auto& thread : _threads) {
        thread.request_stop();
    }
    _threads.clear();
}

void WorkerPool::Run(Task task)
{
    {
        const std::scoped_lock lock(_mutex);
        _tasks.push_back(std::move(task));
    }
    _condition.notify_one();
}

void WorkerPool::Work(const std::stop_token& stop)
{
    SetThreadName("SealThread");
    std::unique_lock lock(_mutex);
    // False only once it is stopped and nothing is left.
    while (_condition.wait(lock, stop, [this] { return !_tasks.empty(); })) {
        auto task = std::move(_tasks.front());
        _tasks.pop_front();
        lock.unlock();
        task();
        // What it holds goes before the next wait.
        task = nullptr;
        lock.lock();
    }
}

} // namespace FastTransport::Protocol
