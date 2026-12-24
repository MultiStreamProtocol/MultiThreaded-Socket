#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <mutex>
#include <stop_token>
#include <sys/inotify.h>
#include <unordered_map>
#include <vector>

#include "IDirectoryWatcher.hpp"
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

class InotifyWatcher : public IDirectoryWatcher {
public:
    InotifyWatcher(std::filesystem::path root, WatchCallback callback, DrainHooks drainHooks);
    ~InotifyWatcher() override;

    InotifyWatcher(const InotifyWatcher&) = delete;
    InotifyWatcher& operator=(const InotifyWatcher&) = delete;
    InotifyWatcher(InotifyWatcher&&) = delete;
    InotifyWatcher& operator=(InotifyWatcher&&) = delete;

    void Run(std::stop_token stop);

    int Watch(const std::filesystem::path& directory) override;
    void Unwatch(int watch) override;
    [[nodiscard]] bool IsWatched(int watch) const override;

private:
    struct WatchedDirectory {
        std::filesystem::path path;
        int holders = 0; // Watch calls without their Unwatch
    } __attribute__((aligned(64)));
    // A directory on its way from one name to another: its watches and those
    // below it.
    struct Move {
        std::filesystem::path from;
        std::vector<int> watches;
    } __attribute__((aligned(64)));

    // All need _mutex.
    int AddWatch(const std::filesystem::path& directory);
    void RemoveWatch(int watchDesc);
    [[nodiscard]] std::vector<int> WatchesBelow(const std::filesystem::path& directory) const;
    void NoteMovedFrom(std::uint32_t cookie, const std::filesystem::path& from);
    void NoteMovedTo(std::uint32_t cookie, const std::filesystem::path& target);
    // The queue is empty: what has not turned up again left the tree.
    void EndMoves();
    // Events were lost, renames too: checks that every watch still belongs to
    // its path.
    void CheckPaths();

    void ProcessEvent(const struct inotify_event* event);

    std::filesystem::path _root;
    WatchCallback _callback;
    DrainHooks _drainHooks;
    int _inotifyFd = -1;
    int _stopFd = -1;
    // Watch and Unwatch come from the main queue, the rest runs on the
    // watcher's thread. The kernel gives a directory the same descriptor each
    // time and never uses one again.
    mutable std::mutex _mutex;
    std::unordered_map<int, WatchedDirectory> _watches;
    std::unordered_map<std::uint32_t, Move> _moves; // by the cookie of the event pair
    // What a moved directory took the place of (RENAME_EXCHANGE): it moves on
    // with the next event pair.
    std::map<std::filesystem::path, std::vector<int>> _displaced;
};

} // namespace FastTransport::FileSystem
