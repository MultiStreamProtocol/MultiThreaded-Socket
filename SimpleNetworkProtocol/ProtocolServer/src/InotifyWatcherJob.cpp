#include "InotifyWatcherJob.hpp"

#include <memory>
#include <stop_token>

#include "FileTree.hpp"
#include "ForgetOwnChangesJob.hpp"
#include "IServerTaskScheduler.hpp"
#include "ITaskScheduler.hpp"
#include "InotifyWatcher.hpp"
#include "Logger.hpp"
#include "ProcessInotifyEventJob.hpp"

#define TRACER() TRACE_LOGGER() << "[InotifyWatcherJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

InotifyWatcherJob::InotifyWatcherJob(const std::filesystem::path& root, FileTree& fileTree, ITaskScheduler& scheduler)
    : _watcher(std::make_shared<FileSystem::InotifyWatcher>(
          root,
          // The watcher invokes this callback on the inotify queue thread; we
          // must NOT touch FileTree here. Instead, marshal the event onto the
          // mainQueue (via ProcessInotifyEventJob) where all other server-side
          // tree mutations are serialized.
          [&fileTree, &scheduler](const FileSystem::WatchEvent& event) {
              scheduler.Schedule(std::make_unique<ProcessInotifyEventJob>(event, fileTree));
          },
          // Echo suppression (see FileSystem::OwnChanges). Both hooks run on
          // the watcher thread; the drained one schedules after the events.
          FileSystem::DrainHooks {
              .passStart = [this, &fileTree] { _passSequence = fileTree.GetServerFiles().GetOwnChanges().StartPass(); },
              .drained = [this, &fileTree, &scheduler] { scheduler.Schedule(std::make_unique<ForgetOwnChangesJob>(_passSequence, fileTree)); },
              .drainFd = fileTree.GetServerFiles().GetOwnChanges().DrainFd(),
          }))
    , _fileTree(fileTree)
    , _scheduler(scheduler)
{
    fileTree.GetServerFiles().SetDirectoryWatcher(_watcher);
}

void InotifyWatcherJob::ExecuteMainRead(std::stop_token stop, ITaskScheduler& /*scheduler*/)
{
    TRACER() << "Starting inotify watch loop";
    _watcher->Run(stop);
    TRACER() << "Inotify watch loop stopped";
}

void InotifyWatcherJob::Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    // See FuseNetworkJob::Accept for rationale on static_cast over dynamic_cast.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
    std::unique_ptr<InotifyWatcherJob> typedJob(static_cast<InotifyWatcherJob*>(job.release()));
    dynamic_cast<IServerTaskScheduler&>(scheduler).ScheduleInotifyWatcherJob(std::move(typedJob));
}

} // namespace FastTransport::TaskQueue
