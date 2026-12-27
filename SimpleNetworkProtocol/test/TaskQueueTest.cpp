#include "Queue.hpp"
#include <gtest/gtest.h>

#include <future>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <utility>

namespace FastTransport::TaskQueue {

TEST(TaskQueueTest, TaskThatThrowsDoesNotStopTheQueue)
{
    std::promise<int> result;
    auto future = result.get_future();
    TaskQueue queue;

    queue.Async([](std::stop_token /*stop*/) { throw std::runtime_error("failed"); });
    queue.Async([&result, value = std::make_unique<int>(5)](std::stop_token /*stop*/) { result.set_value(*value); });

    EXPECT_EQ(future.get(), 5);
}

} // namespace FastTransport::TaskQueue
