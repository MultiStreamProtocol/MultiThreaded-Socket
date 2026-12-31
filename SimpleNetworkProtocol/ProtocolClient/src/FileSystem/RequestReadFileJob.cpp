#include "RequestReadFileJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <memory>
#include <stop_token>
#include <utility>

#include "FinishFetchJob.hpp"
#include "ITaskScheduler.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestReadFileJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestReadFileJob::RequestReadFileJob(std::uint64_t fetchId, std::shared_ptr<FileSystem::Leaf> leaf, size_t size, off_t offset, off_t skipped, FileSystem::RemoteFileId remoteFile)
    : _fetchId(fetchId)
    , _leaf(std::move(leaf))
    , _size(size)
    , _offset(offset)
    , _skipped(skipped)
    , _remoteFile(remoteFile)
{
}

FuseNetworkJob::Message RequestReadFileJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReadFileJob::ExecuteMain");
    TRACER() << "Execute"
             << " fetch: " << _fetchId
             << " size: " << _size
             << " offset: " << _offset
             << " skipped: " << _skipped
             << " remoteFile: " << _remoteFile;

    OvertakeOthers(_leaf.get());
    writer << MessageType::RequestRead;
    writer << _fetchId;
    writer << _size;
    writer << _offset;
    writer << _skipped;
    writer << _remoteFile;

    return {};
}

void RequestReadFileJob::OnFailed()
{
    AddCacheJob(std::make_unique<FinishFetchJob>(_fetchId, _remoteFile, EIO, Message()));
}

} // namespace FastTransport::TaskQueue
