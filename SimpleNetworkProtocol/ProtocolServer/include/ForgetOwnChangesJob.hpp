#pragma once

#include <cstdint>
#include <functional>
#include <stop_token>

#include "MainReadJob.hpp"

namespace FastTransport::FileSystem {
class FileTree;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

class ITaskScheduler;

// Scheduled by the inotify watcher once it has read its queue empty, after the
// ProcessInotifyEventJobs of the events it read. Ends the echo suppression of
// the changes up to `sequence` (see FileSystem::OwnChanges).
class ForgetOwnChangesJob : public MainReadJob {
public:
    ForgetOwnChangesJob(std::uint64_t sequence, FileSystem::FileTree& fileTree);
    void ExecuteMainRead(std::stop_token stop, ITaskScheduler& scheduler) override;

private:
    std::uint64_t _sequence;
    std::reference_wrapper<FileSystem::FileTree> _fileTree;
};

} // namespace FastTransport::TaskQueue
