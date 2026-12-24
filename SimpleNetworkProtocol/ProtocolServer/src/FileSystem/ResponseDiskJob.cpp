#include "ResponseDiskJob.hpp"

#include <memory>
#include <utility>

#include "IServerTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

void ResponseDiskJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // See FuseNetworkJob::Accept for rationale on static_cast over dynamic_cast.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<ResponseDiskJob> typedJob(static_cast<ResponseDiskJob*>(job.release()));
    dynamic_cast<IServerTaskScheduler&>(scheduler).ScheduleResponseDiskJob(std::move(typedJob));
}

} // namespace FastTransport::TaskQueue
