#pragma once

#include <cstdint>
#include <functional>
#include <stop_token>
#include <thread>

#include "LockedList.hpp"
#include "MultiList.hpp"

namespace FastTransport::TaskQueue {

class ITaskQueue {
public:
    using Task = std::move_only_function<void(std::stop_token)>;

    virtual void Async(Task&& task) = 0;

    ITaskQueue() = default;
    ITaskQueue(const ITaskQueue&) = delete;
    ITaskQueue(ITaskQueue&&) = delete;
    ITaskQueue& operator=(const ITaskQueue&) = delete;
    ITaskQueue& operator=(ITaskQueue&&) = delete;
    virtual ~ITaskQueue() = default;
};

class TaskQueue : public ITaskQueue {
private:
    using LockedList = FastTransport::Containers::LockedList<Task>;
    using List = FastTransport::Containers::MultiList<Task>;

    static constexpr int MaxTaskQueueSize = 100;

public:
    TaskQueue();
    // Runs after the tasks before it. One that throws does not stop the queue.
    void Async(Task&& task) override;

    void RequestStop() noexcept { _workerThread.request_stop(); }
    void Join() noexcept
    {
        if (_workerThread.joinable()) {
            _workerThread.join();
        }
    }

private:
    LockedList _taskQueue;
    std::jthread _workerThread;

    static void ProcessQueue(std::stop_token stop, TaskQueue& taskQueue);
};

} // namespace FastTransport::TaskQueue
