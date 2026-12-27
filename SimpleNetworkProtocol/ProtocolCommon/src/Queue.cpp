#include "Queue.hpp"

#include <exception>
#include <stop_token>
#include <utility>

#include "Logger.hpp"

namespace FastTransport::TaskQueue {

TaskQueue::TaskQueue()
    : _workerThread(ProcessQueue, std::ref(*this))
{
}

void TaskQueue::Async(Task&& task)
{
    _taskQueue.LockedPushBack(std::move(task));
    _taskQueue.NotifyAll();
}

void TaskQueue::ProcessQueue(std::stop_token stop, TaskQueue& queue)
{
    while (queue._taskQueue.Wait(stop)) {
        List taskQueue;

        queue._taskQueue.LockedSwap(taskQueue);
        TRACE_LOGGER() << "Task queue size: " << taskQueue.size();

        for (auto& task : taskQueue) {
            try {
                task(stop);
            } catch (const std::exception& e) {
                LOGGER() << "[TaskQueue] " << "a task failed: " << e.what();
            } catch (...) {
                LOGGER() << "[TaskQueue] " << "a task failed";
            }
        }

        queue._taskQueue.NotifyAll();
    }
}
} // namespace FastTransport::TaskQueue
