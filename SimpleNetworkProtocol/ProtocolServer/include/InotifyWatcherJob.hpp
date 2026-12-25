#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stop_token>

#include "FileTree.hpp"
#include "InotifyWatcher.hpp"
#include "MainReadJob.hpp"

namespace FastTransport::TaskQueue {

class ITaskScheduler;

class InotifyWatcherJob : public MainReadJob {
    using FileTree = FileSystem::FileTree;

public:
    InotifyWatcherJob(const std::filesystem::path& root, FileTree& fileTree, ITaskScheduler& scheduler);

    void ExecuteMainRead(std::stop_token stop, ITaskScheduler& scheduler) override;
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;

private:
    // Shared with the tree, whose requests add watches (WatchDirectory).
    std::shared_ptr<FileSystem::InotifyWatcher> _watcher;
    std::reference_wrapper<FileTree> _fileTree;
    std::reference_wrapper<ITaskScheduler> _scheduler;
    // The OwnChanges sequence of the current read pass (watcher thread only).
    std::uint64_t _passSequence = 0;
};

} // namespace FastTransport::TaskQueue
