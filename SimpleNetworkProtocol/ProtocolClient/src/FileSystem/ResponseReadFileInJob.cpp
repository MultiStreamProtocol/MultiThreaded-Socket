#include "ResponseReadFileInJob.hpp"

#include <Tracy.hpp>
#include <cerrno>
#include <cstdint>
#include <memory>
#include <stop_token>
#include <utility>

#include "FinishFetchJob.hpp"
#include "IClientTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "Logger.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestReleaseAheadJob.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadFileInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseReadFileInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& /*fileTree*/)
{
    ZoneScopedN("ResponseReadFileInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t fetchId = 0;
    auto remoteFile = FileSystem::RemoteFileId::Invalid;
    int error = 0;
    reader >> fetchId;
    reader >> remoteFile;
    reader >> error;

    TRACER() << "Execute"
             << " fetch=" << fetchId
             << " remoteFile=" << remoteFile
             << " error=" << error;

    if (FileSystem::IsAheadFile(remoteFile)) {
        scheduler.Schedule(std::make_unique<RequestReleaseAheadJob>(remoteFile));
    }

    Message data;
    if (error == 0) {
        reader >> data;
    }
    if (reader.IsBad()) {
        // Without data it would mean the end of the file.
        error = EIO;
    }

    // The fetch and the leaf belong to the cacheTreeQueue, and this thread is free for the next answer.
    dynamic_cast<IClientTaskScheduler&>(scheduler).ScheduleCacheTreeJob(std::make_unique<FinishFetchJob>(fetchId, remoteFile, error, std::move(data)));
    return {};
}

} // namespace FastTransport::TaskQueue
