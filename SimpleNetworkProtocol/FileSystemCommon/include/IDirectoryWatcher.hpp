#pragma once

#include <filesystem>

namespace FastTransport::FileSystem {

// Server: reports changes made in directories behind the client's back. Only
// the directories the client uses are watched (ServerFiles::WatchDirectory).
// Called on the main queue.
class IDirectoryWatcher {
public:
    static constexpr int NotWatched = -1;

    IDirectoryWatcher() = default;
    IDirectoryWatcher(const IDirectoryWatcher&) = delete;
    IDirectoryWatcher(IDirectoryWatcher&&) = delete;
    IDirectoryWatcher& operator=(const IDirectoryWatcher&) = delete;
    IDirectoryWatcher& operator=(IDirectoryWatcher&&) = delete;
    virtual ~IDirectoryWatcher() = default;

    // Every change in `directory` from now on is reported, not those in its
    // subdirectories. Returns the id of the watch, or NotWatched on failure.
    // A directory watched already gives the same id; it takes as many Unwatch
    // calls.
    virtual int Watch(const std::filesystem::path& directory) = 0;
    virtual void Unwatch(int watch) = 0;
    // A watch ends by itself when its directory is deleted or leaves the tree.
    [[nodiscard]] virtual bool IsWatched(int watch) const = 0;
};

} // namespace FastTransport::FileSystem
