#pragma once

#include <exception>
#include <stdexcept>
#include <string>
#include <utility>

#include "Job.hpp"

namespace FastTransport::TaskQueue {

// Calls `run`, which runs `job`, and returns its result. An exception goes on with
// the name of the job in front. It is logged by the queue (TaskQueue::ProcessQueue),
// not here. Wrap only the call that runs the job, and do not nest it.
template <class Fn>
decltype(auto) RunJob(const Job& job, Fn&& run)
{
    try {
        return std::forward<Fn>(run)();
    } catch (const std::exception& e) {
        throw std::runtime_error(job.GetName() + ": " + e.what());
    } catch (...) {
        throw std::runtime_error(job.GetName() + ": unknown exception");
    }
}

} // namespace FastTransport::TaskQueue
