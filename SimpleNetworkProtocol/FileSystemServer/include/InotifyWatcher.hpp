#pragma once

#include <filesystem>
#include <functional>
#include <stop_token>
#include <sys/inotify.h>
#include <unordered_map>
#include <unordered_set>

#include "WatchEventType.hpp"

namespace FastTransport::FileSystem {

struct WatchEvent {
    std::filesystem::path path;
    std::filesystem::path name;
    WatchEventType type;
    bool isDir;
} __attribute__((aligned(128)));

using WatchCallback = std::function<void(const WatchEvent&)>;
// Optional hooks around each pass that reads the inotify queue until it is
// empty. passStart runs before the first read and drained after the read that
// found the queue empty: by then every event of a change made before
// passStart has been passed to the WatchCallback. If drainFd is not -1, the
// watcher also runs a pass when it becomes readable (passStart must reset it).
struct DrainHooks {
    std::function<void()> passStart;
    std::function<void()> drained;
    int drainFd = -1;
} __attribute__((aligned(128)));

class InotifyWatcher {
public:
    InotifyWatcher(std::filesystem::path root, WatchCallback callback, DrainHooks drainHooks);
    ~InotifyWatcher();

    InotifyWatcher(const InotifyWatcher&) = delete;
    InotifyWatcher& operator=(const InotifyWatcher&) = delete;
    InotifyWatcher(InotifyWatcher&&) = delete;
    InotifyWatcher& operator=(InotifyWatcher&&) = delete;

    void Run(std::stop_token stop);

private:
    void AddWatch(const std::filesystem::path& dir);
    // The directory `dir` was moved away: its watches and those below it go to
    // _movedAway. Where it turns up in the tree again, AddWatch takes them
    // back under the new paths; the kernel gives a directory the same watch
    // descriptor, so no event in between is lost.
    void NoteMovedAway(const std::filesystem::path& dir);
    // The queue is empty: what has not turned up left the tree.
    void RemoveMovedAway();
    void ProcessEvent(const struct inotify_event* event);

    std::filesystem::path _root;
    WatchCallback _callback;
    DrainHooks _drainHooks;
    int _inotifyFd = -1;
    int _stopFd = -1;
    std::unordered_map<int, std::filesystem::path> _wdToPath;
    std::unordered_set<int> _movedAway;
};

} // namespace FastTransport::FileSystem
