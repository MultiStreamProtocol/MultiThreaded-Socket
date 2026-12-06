#pragma once

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <string>
#include <unordered_map>

namespace FastTransport::FileSystem {

// Paths the server changed on behalf of the client. The inotify events those
// changes cause are echoes: the client changed the name itself and its kernel
// already knows. Sending them back would make the client drop the entries and
// pages it just cached, which costs a lookup or a read over the network.
//
// A request handler Adds a path after its last syscall, so the events of the
// change are already queued in inotify. Add also wakes the watcher through
// DrainFd. The watcher calls StartPass before it reads, reads the queue empty,
// and then has the main queue ForgetUpTo the sequence StartPass returned: the
// echoes are processed by then, and later events on the path come from
// somewhere else again.
//
// Add, IsOwnChange and ForgetUpTo run on the main queue; StartPass and DrainFd
// on the watcher thread.
class OwnChanges {
public:
    OwnChanges();
    ~OwnChanges();
    OwnChanges(const OwnChanges&) = delete;
    OwnChanges(OwnChanges&&) = delete;
    OwnChanges& operator=(const OwnChanges&) = delete;
    OwnChanges& operator=(OwnChanges&&) = delete;

    void Add(const std::filesystem::path& path);
    [[nodiscard]] bool IsOwnChange(const std::filesystem::path& path) const;
    void ForgetUpTo(std::uint64_t sequence);

    // An eventfd that becomes readable after an Add: the watcher reads the
    // inotify queue even if no event wakes it.
    [[nodiscard]] int DrainFd() const noexcept { return _drainFd; }
    // Returns the sequence that the following read of the queue covers.
    [[nodiscard]] std::uint64_t StartPass();

private:
    std::atomic<std::uint64_t> _sequence { 0 };
    std::atomic<bool> _drainRequested { false };
    int _drainFd;
    std::unordered_map<std::string, std::uint64_t> _paths;
};

} // namespace FastTransport::FileSystem
