#include "ResponseForgetMultiInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <stop_token>

#include "Logger.hpp"

namespace FastTransport::TaskQueue {

FuseNetworkJob::Message ResponseForgetMultiInJob::ExecuteMain(std::stop_token /*stop*/, Writer& /*writer*/)
{
    ZoneScopedN("ResponseForgetMultiInJob::ExecuteMain");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    reader >> requestId;

    // A forget never waits for an answer (RequestForgetMultiJob).
    LOGGER() << "[ResponseForgetMultiInJob] " << "answer to an unknown request: " << requestId;
    return {};
}

} // namespace FastTransport::TaskQueue
